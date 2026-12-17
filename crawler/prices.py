"""Latest prices for the Brain 3D dashboard's 500 companies, from Yahoo Finance.

    python crawler/prices.py    writes data/prices.json: {"updated": ..., "q": {"AAPL": [price, change_pct], ...}}

change_pct is the move from the previous close. The prices workflow runs this every 30 minutes during market hours
and commits data/prices.json, which the page reads.
"""

from __future__ import annotations

import json
import math
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
TICKERS = Path(__file__).with_name("tickers.txt")
OUT = ROOT / "data" / "prices.json"


def yahoo(t: str) -> str:
    return t.replace(".", "-")          # BRK.B on the dashboard is BRK-B on Yahoo


def quotes(close: pd.DataFrame, tickers: list[str]) -> dict:
    """{ticker: [last price, % change from the previous close]} from a frame of daily closes (one column each)."""
    out = {}
    for t in tickers:
        col = yahoo(t)
        if col not in close:
            continue
        s = close[col].dropna()
        if len(s) < 2:
            continue
        last, prev = float(s.iloc[-1]), float(s.iloc[-2])
        if not (math.isfinite(last) and math.isfinite(prev)) or prev <= 0:
            continue
        out[t] = [round(last, 2), round(100 * (last / prev - 1), 2)]
    return out


def main() -> None:
    import yfinance as yf
    tickers = [t.strip() for t in TICKERS.read_text().split() if t.strip()]
    df = yf.download([yahoo(t) for t in tickers], period="5d", interval="1d", auto_adjust=False,
                     progress=False, threads=True)
    q = quotes(df["Close"], tickers)
    if len(q) < len(tickers) // 2:
        raise SystemExit(f"Only {len(q)} of {len(tickers)} prices came back; not writing the file.")
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps({"updated": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), "q": q},
                              separators=(",", ":")) + "\n")
    print(f"Wrote {len(q)} of {len(tickers)} prices to {OUT.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
