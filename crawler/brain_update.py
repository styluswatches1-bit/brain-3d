#!/usr/bin/env python3
"""Brain 3D updater: keeps the dashboard's SEC filings current.

Reads data/companies.json (the Brain's 500 companies), pulls their recent
8-K, 10-Q and 10-K filings from SEC EDGAR, and rewrites data/filings.json and
data/status.json in the format index.html reads. Headlines come from each
8-K's press release (Exhibit 99) or, without one, from the first item's text.

    python3 brain_update.py --dir <folder that holds data/>

Standard library only (Python 3.9+). Stays under SEC's fair-access limit of
10 requests a second and sends a declared User-Agent, as SEC asks.
Exit codes: 0 written, 2 SEC unreachable or refused, 3 too many failures.
"""
import argparse
import json
import os
import re
import sys
import threading
import time
import zlib
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from html.parser import HTMLParser
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

NY = ZoneInfo('America/New_York')
FORMS = {'8-K', '8-K/A', '10-Q', '10-Q/A', '10-K', '10-K/A'}
SUBS = 'https://data.sec.gov/submissions/'
ARCH = 'https://www.sec.gov/Archives/edgar/data/{cik}/{nodash}/'
# SEC asks for a name and a contact email here; without the email it answers 403
# ("Your Request Originates from an Undeclared Automated Tool").
# Set it in the BRAIN_UA environment variable (a GitHub secret), so the address stays out of this public repo.
DEFAULT_UA = ''
# When the scheduled task runs (America/Chicago): minute, hours, weekdays (Mon=1).
DEFAULT_SCHEDULE = '37 7,11,15,17,21 1-5'
SCHEDULE_TZ = 'America/Chicago'

LABELS = {
    '1.01': 'Material agreement', '1.02': 'Agreement ended', '1.03': 'Bankruptcy',
    '1.04': 'Mine safety', '1.05': 'Cybersecurity incident',
    '2.01': 'Acquisition or sale', '2.02': 'Earnings results', '2.03': 'New debt obligation',
    '2.04': 'Debt obligation triggered', '2.05': 'Restructuring costs', '2.06': 'Impairment',
    '3.01': 'Listing notice', '3.02': 'Unregistered share sale', '3.03': 'Shareholder rights change',
    '4.01': 'Auditor change', '4.02': 'Non-reliance on financials',
    '5.01': 'Change in control', '5.02': 'Leadership change', '5.03': 'Bylaws change',
    '5.04': 'Benefit plan blackout', '5.05': 'Ethics code change', '5.06': 'Shell status change',
    '5.07': 'Shareholder vote results', '5.08': 'Director nominations',
    '7.01': 'Reg FD disclosure', '8.01': 'Other events', '9.01': 'Exhibits',
}
PRIORITY = ['1.03', '4.02', '1.05', '5.01', '2.01', '2.02', '1.01', '1.02', '2.05', '2.06',
            '5.02', '2.03', '2.04', '3.01', '4.01', '3.03', '5.07', '5.03', '3.02', '5.08',
            '5.05', '5.04', '5.06', '1.04', '8.01', '7.01', '9.01']
MONTHS = ('January', 'February', 'March', 'April', 'May', 'June', 'July', 'August',
          'September', 'October', 'November', 'December')
MON_RE = r'(?:jan|feb|mar|apr|may|jun|jul|aug|sep|sept|oct|nov|dec)[a-z]*\.?'


# ---------------------------------------------------------------- network
class Limiter:
    def __init__(self, rate):
        self.gap, self.lock, self.next = 1.0 / rate, threading.Lock(), 0.0

    def wait(self):
        with self.lock:
            t = max(time.monotonic(), self.next)
            self.next = t + self.gap
        d = t - time.monotonic()
        if d > 0:
            time.sleep(d)


class Refused(Exception):
    pass


class Sec:
    def __init__(self, ua, rate=8.0, timeout=30):
        self.ua, self.timeout, self.lim = ua, timeout, Limiter(rate)
        self.lock = threading.Lock()
        self.requests = 0

    def get(self, url, limit=None):
        """GET url; returns bytes (at most `limit` after decompression) or None for 404."""
        last = None
        for attempt in range(4):
            self.lim.wait()
            with self.lock:
                self.requests += 1
            req = Request(url, headers={'User-Agent': self.ua, 'Accept-Encoding': 'gzip, deflate'})
            try:
                with urlopen(req, timeout=self.timeout) as r:
                    return self._read(r, (r.headers.get('Content-Encoding') or '').lower(), limit)
            except HTTPError as e:
                if e.code == 404:
                    return None
                if e.code == 403:
                    raw = e.read(20000)
                    if (e.headers.get('Content-Encoding') or '').lower() in ('gzip', 'deflate', 'x-gzip'):
                        try:  # SEC's error page comes gzipped; read it so the reason shows
                            raw = zlib.decompressobj(47).decompress(raw)
                        except zlib.error:
                            pass
                    body = raw.decode('latin-1', 'replace')
                    raise Refused('SEC refused the request (403)' +
                                  (': undeclared automated tool, set --ua' if 'ndeclared' in body else ''))
                if e.code in (429, 500, 502, 503, 504):
                    last = e
                    time.sleep(3 * (attempt + 1) ** 2)
                    continue
                raise
            except (URLError, TimeoutError, ConnectionError, OSError) as e:
                if 'CONNECT tunnel failed' in str(e) or 'Tunnel connection failed' in str(e):
                    raise Refused('this workspace is not allowed to reach SEC (' + str(e) + ')')
                last = e
                time.sleep(2 * (attempt + 1))
        raise RuntimeError(f'gave up on {url}: {last}')

    @staticmethod
    def _read(r, enc, limit):
        if enc in ('gzip', 'deflate', 'x-gzip'):
            d, out = zlib.decompressobj(47), bytearray()
            while True:
                chunk = r.read(65536)
                if not chunk:
                    break
                out += d.decompress(chunk)
                if limit and len(out) >= limit:
                    return bytes(out[:limit])
            out += d.flush()
            return bytes(out)
        return r.read(limit) if limit else r.read()


# ---------------------------------------------------------------- html to text
BLOCK = {'p', 'div', 'tr', 'td', 'th', 'li', 'ul', 'ol', 'h1', 'h2', 'h3', 'h4', 'h5', 'h6',
         'table', 'center', 'section', 'article', 'blockquote', 'pre', 'dt', 'dd', 'body'}
VOID = {'br', 'img', 'hr', 'meta', 'link', 'input', 'col', 'area', 'base', 'wbr', 'source'}
HIDE = {'script', 'style', 'head', 'title', 'ix:header', 'noscript'}


class Blocks(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.out, self.buf, self.stack, self.hidden = [], [], [], 0

    def flush(self):
        t = ' '.join(''.join(self.buf).split())
        self.buf = []
        if t:
            self.out.append(t)

    def handle_starttag(self, tag, attrs):
        if tag in VOID:
            if tag == 'br':
                self.flush()
            return
        style = (dict(attrs).get('style') or '').replace(' ', '').lower()
        hide = tag in HIDE or 'display:none' in style
        if tag in BLOCK:
            self.flush()
        self.stack.append((tag, hide))
        self.hidden += hide

    def handle_startendtag(self, tag, attrs):
        if tag == 'br' or tag in BLOCK:
            self.flush()

    def handle_endtag(self, tag):
        for i in range(len(self.stack) - 1, -1, -1):
            if self.stack[i][0] == tag:
                self.hidden -= sum(h for _, h in self.stack[i:])
                del self.stack[i:]
                break
        if tag in BLOCK:
            self.flush()

    def handle_data(self, d):
        if self.hidden <= 0:
            self.buf.append(d)


def text_blocks(raw):
    s = raw.decode('utf-8', 'replace') if isinstance(raw, bytes) else raw
    if '<' not in s[:5000]:
        return [' '.join(p.split()) for p in re.split(r'\n\s*\n', s) if p.strip()]
    p = Blocks()
    try:
        p.feed(s)
        p.close()
    except Exception:
        pass
    p.flush()
    return p.out


# ---------------------------------------------------------------- headlines
SMALL = {'a', 'an', 'and', 'as', 'at', 'but', 'by', 'for', 'from', 'in', 'into', 'of', 'on',
         'or', 'over', 'the', 'to', 'up', 'vs', 'with'}
ABBR = {'inc', 'co', 'corp', 'ltd', 'llc', 'l.p', 'n.a', 'u.s', 'no', 'nos', 'mr', 'mrs', 'ms',
        'dr', 'jr', 'sr', 'st', 'vs', 'approx', 'e.g', 'i.e', 'p.m', 'a.m', 'plc', 'n.v', 's.a',
        'u.k', 'dept', 'est', 'fig', 'sec', 'rev'}
SKIP_RE = re.compile(r'^(exhibit\b|ex-?\s*99|\(?for immediate release|immediate release|news release|'
                     r'press release|news\b|media\b|investors?\b|contacts?\b|source\b|page \d|'
                     r'earnings release|financial release|table of contents)', re.I)
DATELINE_RE = re.compile(r'/\s*PRNewswire|Business\s*Wire|GLOBE\s*NEWSWIRE|ACCESS\s*WIRE|'
                         r'\btoday\s+(?:announced|reported|released|said|declared|named|provided)\b', re.I)
DATE_ONLY_RE = re.compile(rf'^(?:(?:mon|tues|wednes|thurs|fri|satur|sun)day,?\s*)?{MON_RE}\s+\d{{1,2}},?\s+\d{{4}}\.?$', re.I)
ADDRESS_RE = re.compile(r'\b[A-Z]{2}\s+\d{5}(?:-\d{4})?\b|\b(?:suite|street|avenue|boulevard|parkway|drive|road)\b.*\d', re.I)
PHONE_RE = re.compile(r'\(\d{3}\)\s*\d{3}|\b\d{3}[-.]\d{3}[-.]\d{4}\b|@|www\.|https?://', re.I)
ITEM_RE = re.compile(r'^item\s*(\d)\s*\.\s*(\d{2})\b\.?', re.I)
DEFINED_RE = re.compile(r'\s*\((?:collectively,?\s+|each,?\s+an?\s+|together,?\s+)?(?:the\s+)?[“"][^”"]{1,48}[”"]'
                        r'(?:,?\s*(?:or|and)\s+(?:the\s+)?[“"][^”"]{1,48}[”"])*\)', re.I)
TICKER_RE = re.compile(r'\s*\((?:NYSE|NASDAQ|Nasdaq|NYSE American|Cboe|TSX|LSE)[^)]{0,40}\)')


def smart_title(s):
    letters = [c for c in s if c.isalpha()]
    if not letters or sum(c.isupper() for c in letters) / len(letters) < 0.8:
        return s
    words = s.lower().split(' ')
    out = []
    for i, w in enumerate(words):
        if i and w in SMALL:
            out.append(w)
        elif any(c.isdigit() for c in w):
            out.append(w.upper() if re.fullmatch(r'q[1-4]|[1-4]q\d*|fy\d+|h[12]', w) else w)
        else:
            out.append(w[:1].upper() + w[1:])
    return ' '.join(out)


def clip(s, n=150):
    s = ' '.join(s.split()).strip(' -–—:;,')
    if len(s) <= n:
        return s
    cut = s[:n].rsplit(' ', 1)[0].rstrip(',;:-–—')
    return cut + '…'


def first_sentence(t):
    for m in re.finditer(r'[.!?](?=\s+[A-Z“"(])', t):
        before = t[:m.start()].rsplit(' ', 1)[-1].lower().strip('(“"')
        if before in ABBR or re.fullmatch(r'[a-z]', before) or re.fullmatch(r'(?:[a-z]\.)+[a-z]', before):
            continue
        if m.start() < 25:
            continue
        return t[:m.start() + 1]
    return t


def company_words(co):
    n = co['n'].lower()
    base = re.sub(r'[,.]|\b(inc|corp|corporation|co|company|holdings|group|plc|ltd|n\.v|s\.a)\b', ' ', n)
    return n, ' '.join(base.split())


def tidy_sentence(s, co):
    s = re.sub(rf'^(?:on|effective|as of|effective as of|on and effective as of|on and effective)\s+'
               rf'(?:{MON_RE}\s+\d{{1,2}},?\s+\d{{4}})\s*(?:\([^)]*\))?\s*,?\s*', '', s, flags=re.I)
    s = DEFINED_RE.sub('', s)
    s = TICKER_RE.sub('', s)
    s = re.sub(r'\b[Tt]he (?:Company|Registrant|Corporation)(’s|\'s)?', lambda m: co['n'] + (m.group(1) or ''), s, count=1)
    s = s.replace(' today announced that ', ' announced that ').replace(' today announced ', ' announced ')
    s = s.replace(' today reported ', ' reported ').replace(' today declared ', ' declared ')
    s = re.sub(r'\s+([,.;])', r'\1', s)
    s = s.strip()
    if s:
        s = s[0].upper() + s[1:]
    return clip(s.rstrip('.'), 160)


def press_headline(raw, co):
    full, short = company_words(co)
    for b in text_blocks(raw)[:90]:
        low = b.lower().strip(' .,')
        if DATELINE_RE.search(b) and len(b) > 90:
            body = re.split(r'\s(?:--|—|–)\s|/PRNewswire/\s*|/\s*PRNewswire\s*/', b, maxsplit=1)
            return tidy_sentence(first_sentence(body[-1].strip(' -–—')), co)
        if len(b) < 18 or len(b) > 230 or len(b.split()) < 4:
            continue
        if SKIP_RE.match(b) or DATE_ONLY_RE.match(b) or PHONE_RE.search(b) or ADDRESS_RE.search(b):
            continue
        if low in (full, short) or re.fullmatch(r'[\W\d_]+', b) or b.endswith(':'):
            continue
        if re.fullmatch(r'[^()]*\((?:nyse|nasdaq)[^)]*\)\.?', low):
            continue
        return clip(smart_title(b).rstrip('.'), 150)
    return ''


def heading_like(b):
    """Item titles are capitalized word lists; prose has lowercase content words."""
    words = re.findall(r"[A-Za-z][A-Za-z'’-]*", b)
    lower = [w for w in words if w[0].islower() and w.lower() not in SMALL]
    return len(lower) < 3


def item_sentence(raw, co):
    blocks = text_blocks(raw)
    for k, b in enumerate(blocks):
        m = ITEM_RE.match(b)
        if not m or f'{m.group(1)}.{m.group(2)}' == '9.01':
            continue
        rest = b[m.end():].strip(' .')
        cands = [rest] if (rest and not heading_like(rest)) else []
        cands += blocks[k + 1:k + 10]
        for nb in cands:
            if ITEM_RE.match(nb):
                break
            if len(nb.split()) >= 10 and not heading_like(nb):
                return tidy_sentence(first_sentence(nb), co)
    return ''


def parse_index(raw):
    """Documents listed on a filing's -index.htm page: [(type, url)]."""
    s = raw.decode('utf-8', 'replace') if isinstance(raw, bytes) else raw
    docs = []
    for row in re.findall(r'<tr[^>]*>(.*?)</tr>', s, re.S | re.I):
        cells = re.findall(r'<td[^>]*>(.*?)</td>', row, re.S | re.I)
        if len(cells) < 4:
            continue
        href = re.search(r'href="([^"]+)"', cells[2], re.I)
        if not href:
            continue
        path = href.group(1).replace('/ix?doc=', '')
        typ = re.sub(r'<[^>]+>', '', cells[3]).strip().upper()
        docs.append((typ, path if path.startswith('http') else 'https://www.sec.gov' + path))
    return docs


def headline_8k(sec, f, co):
    idx = sec.get(f['url'], limit=600_000)
    if idx:
        docs = parse_index(idx)
        ex = [u for t, u in docs if re.fullmatch(r'EX-99(\.0?1)?', t)] or \
             [u for t, u in docs if t.startswith('EX-99')]
        for u in ex[:1]:
            if re.search(r'\.(htm|html|txt)$', u, re.I):
                raw = sec.get(u, limit=200_000)
                h = press_headline(raw, co) if raw else ''
                if h:
                    return h
    if f.get('doc') and re.search(r'\.(htm|html|txt)$', f['doc'], re.I):
        raw = sec.get(f['doc'], limit=500_000)
        if raw:
            return item_sentence(raw, co)
    return ''


# ---------------------------------------------------------------- labels
ORD = {'first': 'First', 'second': 'Second', 'third': 'Third', 'fourth': 'Fourth',
       '1': 'First', '2': 'Second', '3': 'Third', '4': 'Fourth'}


def quarter_label(h):
    if not h:
        return ''
    q = re.search(r'\b(first|second|third|fourth)[- ]quarter\b', h, re.I)
    qn = q.group(1).lower() if q else None
    if not qn:
        m = re.search(r'\bQ([1-4])\b|\b([1-4])Q(?:\s*\'?\d{2,4})?\b', h, re.I)
        if m:
            qn = m.group(1) or m.group(2)
    if not qn:
        return 'Full year results' if re.search(r'\b(full[- ]year|annual|year[- ]end)\b.*\bresults\b', h, re.I) else ''
    fiscal = re.search(r'\bfiscal\b|\bFY\s*\'?\d{2,4}\b', h, re.I)
    y = re.search(r'\b(20\d\d)\b', h) or re.search(r'\bFY\s*\'?(\d{2})\b', h, re.I) or \
        re.search(r'\bQ[1-4]\s*\'?(\d{2})\b|\b[1-4]Q\s*\'?(\d{2})\b', h, re.I)
    year = ''
    if y:
        g = next(x for x in y.groups() if x)
        year = g if len(g) == 4 else '20' + g
    lab = ORD[qn] + ' quarter'
    if qn in ('fourth', '4') and re.search(r'\b(full[- ]year|year[- ]end|fiscal year)\b', h, re.I) and \
            re.search(r'\band\b', h, re.I):
        lab += ' and full year'
    if fiscal:
        lab += ' fiscal'
    return (lab + (' ' + year if year else '')).strip()


def long_date(iso):
    try:
        d = date.fromisoformat(iso)
    except ValueError:
        return iso
    return f'{MONTHS[d.month - 1]} {d.day}, {d.year}'


def describe(f):
    """Fill label and head for one filing (head may be refined later for 8-Ks)."""
    form = f['f']
    if form.startswith('10-'):
        per = long_date(f['per']) if f['per'] else ''
        kind = 'annual' if form.startswith('10-K') else 'quarterly'
        amended = form.endswith('/A')
        f['label'] = (('Year ended ' if kind == 'annual' else '') + per) if per else \
            ('Annual report' if kind == 'annual' else 'Quarterly report')
        if amended:
            f['label'] += ' (amended)'
        f['head'] = f"{'Amended ' + kind if amended else kind.capitalize()} report" + \
                    (f' for the period ended {per}' if per else '')
        f['read'] = 1
        return
    items = f['items']
    main = next((i for i in PRIORITY if i in items), items[0] if items else '')
    lab = LABELS.get(main, 'Current report')
    if main == '2.02':
        lab = quarter_label(f.get('head', '')) or lab
    f['label'] = lab + (' (amended)' if form.endswith('/A') else '')


# ---------------------------------------------------------------- schedule
def next_run(spec, tz, now):
    minute, hours, days = spec.split()
    hours = [int(h) for h in hours.split(',')]
    lo, hi = (int(x) for x in days.split('-')) if '-' in days else (int(days), int(days))
    local = now.astimezone(ZoneInfo(tz))
    for add in range(0, 9):
        d = (local + timedelta(days=add)).date()
        if not lo <= d.isoweekday() <= hi:
            continue
        for h in sorted(hours):
            t = datetime(d.year, d.month, d.day, h, int(minute), tzinfo=ZoneInfo(tz))
            if t > local + timedelta(minutes=2):
                return t.astimezone(timezone.utc)
    return None


# ---------------------------------------------------------------- main
def iso(dt):
    return dt.astimezone(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')


def rows_of(block):
    keys = ('accessionNumber', 'filingDate', 'reportDate', 'acceptanceDateTime', 'form', 'items', 'primaryDocument')
    cols = [block.get(k) or [] for k in keys]
    for i in range(len(cols[0])):
        yield {k: (c[i] if i < len(c) else '') for k, c in zip(keys, cols)}


def company_filings(sec, co, start):
    raw = sec.get(f"{SUBS}CIK{co['cik']:010d}.json")
    if raw is None:
        return []
    js = json.loads(raw)
    blocks = [js.get('filings', {}).get('recent', {})]
    dates = blocks[0].get('filingDate') or []
    if dates and min(dates) > start:
        for extra in js.get('filings', {}).get('files', [])[:1]:
            if extra.get('filingTo', '') >= start:
                more = sec.get(SUBS + extra['name'])
                if more:
                    blocks.append(json.loads(more))
    out = []
    for b in blocks:
        for r in rows_of(b):
            if r['form'] not in FORMS or (r['filingDate'] or '') < start:
                continue
            acc, nodash = r['accessionNumber'], r['accessionNumber'].replace('-', '')
            base = ARCH.format(cik=co['cik'], nodash=nodash)
            out.append({
                'id': acc, 'cik': co['cik'], 't': co['t'], 'f': r['form'], 'fd': r['filingDate'],
                'acc': (r['acceptanceDateTime'] or '')[:19] or r['filingDate'],
                'per': r['reportDate'] if r['form'].startswith('10-') else '',
                'items': [x.strip() for x in (r['items'] or '').split(',') if x.strip()],
                'label': '', 'head': '',
                'url': f'{base}{acc}-index.htm',
                'doc': base + r['primaryDocument'] if r['primaryDocument'] else '',
                'read': 0,
            })
    return out


def load(path, default):
    try:
        with open(path, encoding='utf-8') as fh:
            return json.load(fh)
    except (OSError, ValueError):
        return default


def write_json(path, obj, per_line_key=None):
    tmp = path + '.tmp'
    with open(tmp, 'w', encoding='utf-8') as fh:
        if per_line_key:
            rows = obj[per_line_key]
            head = {k: v for k, v in obj.items() if k != per_line_key}
            fh.write(json.dumps(head, ensure_ascii=False)[:-1] + f', "{per_line_key}": [\n')
            fh.write(',\n'.join(json.dumps(r, ensure_ascii=False, separators=(',', ':')) for r in rows))
            fh.write('\n]}\n')
        else:
            json.dump(obj, fh, ensure_ascii=False, indent=1)
            fh.write('\n')
    os.replace(tmp, path)


def fail(data, old_status, msg, code):
    """Report a failed refresh in status.json (once per error, or every 12 hours) so the page shows it."""
    now = datetime.now(timezone.utc)
    try:
        last = datetime.strptime(old_status.get('last_error_at', ''), '%Y-%m-%dT%H:%M:%SZ').replace(tzinfo=timezone.utc)
    except ValueError:
        last = None
    written = False
    if old_status and (old_status.get('last_error') != msg or not last or now - last > timedelta(hours=12)):
        st = dict(old_status, last_error=msg[:200], last_error_at=iso(now))
        write_json(os.path.join(data, 'status.json'), st)
        written = True
    print(json.dumps({'ok': False, 'error': msg, 'status_written': written}))
    return code


def blocked_msg(e):
    s = str(e)
    if 'not allowed to reach SEC' in s:
        return 'sec.gov could not be reached from the GitHub job'
    return s


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    ap.add_argument('--dir', default='.', help='folder that holds data/')
    ap.add_argument('--ua', default=os.environ.get('BRAIN_UA', DEFAULT_UA), help='User-Agent sent to SEC')
    ap.add_argument('--days', type=int, default=60, help='how many days of filings to keep')
    ap.add_argument('--heads', type=int, default=220, help='most 8-K headlines to look up in one run')
    ap.add_argument('--rate', type=float, default=8.0, help='requests a second (SEC allows 10)')
    ap.add_argument('--schedule', default=DEFAULT_SCHEDULE, help='minute hours weekdays, America/Chicago')
    ap.add_argument('--limit', type=int, default=0, help='only the first N companies (testing)')
    a = ap.parse_args(argv)
    if '@' not in a.ua:
        print(json.dumps({'ok': False, 'error': 'set BRAIN_UA (or --ua) to "Name your@email", as SEC asks'}))
        return 2

    t0 = time.monotonic()
    data = os.path.join(a.dir, 'data')
    cos = load(os.path.join(data, 'companies.json'), None)
    if not cos:
        print(json.dumps({'ok': False, 'error': 'data/companies.json missing'}))
        return 3
    companies = cos['companies'][:a.limit] if a.limit else cos['companies']
    by_cik = {c['cik']: c for c in companies}
    old_fil = load(os.path.join(data, 'filings.json'), {}).get('filings', [])
    prev = {f['id']: f for f in old_fil if not f.get('sample')}
    old_status = load(os.path.join(data, 'status.json'), {})

    now = datetime.now(timezone.utc)
    start = (now.astimezone(NY).date() - timedelta(days=a.days)).isoformat()
    sec = Sec(a.ua, rate=a.rate)

    # A quick probe so a blocked network fails fast and clearly.
    try:
        sec.get(f"{SUBS}CIK{companies[0]['cik']:010d}.json", limit=2000)
    except Refused as e:
        return fail(data, old_status, blocked_msg(e), 2)
    except Exception as e:
        return fail(data, old_status, f'SEC did not answer: {e}'[:200], 2)

    found, failed = {}, []

    def pull(co):
        try:
            return co, company_filings(sec, co, start), None
        except Refused:
            raise
        except Exception as e:  # keep going; carry this company's old rows forward
            return co, None, e

    try:
        with ThreadPoolExecutor(max_workers=8) as pool:
            for co, rows, err in pool.map(pull, companies):
                if rows is None:
                    failed.append((co['t'], str(err)[:120]))
                    for f in prev.values():
                        if f['cik'] == co['cik'] and f['fd'] >= start:
                            found[f['id']] = dict(f)
                    continue
                for f in rows:
                    found[f['id']] = f
    except Refused as e:
        return fail(data, old_status, blocked_msg(e), 2)
    if len(failed) > max(10, len(companies) // 10):
        return fail(data, old_status, f'{len(failed)} companies failed, e.g. {failed[0][0]}: {failed[0][1]}', 3)

    # Keep headlines we already have; look up new ones, newest first.
    for f in found.values():
        p = prev.get(f['id'])
        if p and p.get('read'):
            f['head'], f['read'] = p.get('head', ''), 1
        describe(f)
    todo = sorted((f for f in found.values() if f['f'].startswith('8-K') and not f['read']),
                  key=lambda f: f['acc'], reverse=True)[:a.heads]

    def head(f):
        try:
            return f, headline_8k(sec, f, by_cik[f['cik']]), None
        except Refused:
            raise
        except Exception as e:
            return f, '', e

    head_errors = 0
    try:
        with ThreadPoolExecutor(max_workers=8) as pool:
            for f, h, err in pool.map(head, todo):
                if err:
                    head_errors += 1
                    continue
                f['head'], f['read'] = h, 1
                describe(f)
    except Refused as e:
        return fail(data, old_status, blocked_msg(e), 2)

    fil = sorted(found.values(), key=lambda f: (f['acc'], f['id']), reverse=True)[:3000]
    new = [f for f in fil if f['id'] not in prev]
    stamp = iso(now)
    nxt = next_run(a.schedule, SCHEDULE_TZ, now)
    write_json(os.path.join(data, 'filings.json'), {'updated': stamp, 'filings': fil}, per_line_key='filings')
    status = {
        'mode': 'cloud',
        'brand': old_status.get('brand') or 'WB CAPITAL',
        'badge': old_status.get('badge') or 'WB',
        'updated': stamp,
        'last_poll': stamp,
        'next': iso(nxt) if nxt else '',
        'expect_seconds': int((nxt - now).total_seconds()) + 3 * 3600 if nxt else 36 * 3600,
        'companies': len(cos['companies']),
        'filings': len(fil),
        'new': len(new),
        'days': a.days,
        'source': 'SEC EDGAR',
        'state': 'ok',
    }
    write_json(os.path.join(data, 'status.json'), status)
    newest = fil[0] if fil else {}
    print(json.dumps({
        'ok': True, 'filings': len(fil), 'new': len(new), 'headlines_looked_up': len(todo),
        'headline_errors': head_errors, 'headlines_missing': sum(1 for f in fil if f['f'].startswith('8-K') and not f['read']),
        'failed_companies': failed[:10], 'requests': sec.requests, 'seconds': round(time.monotonic() - t0),
        'newest': f"{newest.get('t')} {newest.get('f')} {newest.get('label')} ({newest.get('acc')})" if newest else '',
        'next': status['next'],
    }))
    return 0


if __name__ == '__main__':
    sys.exit(main())
