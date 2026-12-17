# Brain 3D

A 3D map of the S&P 500 grouped by sector, with the companies' latest SEC filings (8-K, 10-Q, 10-K) flowing in
from a crawler node, live price moves, and Wyatt's SPCX paper-trading bot. It's a plain web page (`index.html`)
served by GitHub Pages, and GitHub Actions keep its data current with no other service involved.

| File | Updated by | When |
|---|---|---|
| `data/filings.json`, `data/status.json` | `sec-filings` workflow (`crawler/brain_update.py`, SEC EDGAR) | every 20 min on weekdays, 5 AM-6 PM CT, then hourly to 9 PM |
| `data/prices.json` | `prices` workflow (`crawler/prices.py`, Yahoo Finance) | every 10 min while the market is open |
| `data/bot.json` | the spacex-paper-bot repo's daily, weekly and trade-now runs | after each run |
| `data/companies.json` | by hand | when the index changes |

Secrets: `BRAIN_UA` is the User-Agent sent to SEC ("Name email", as SEC asks). The bot repo pushes `bot.json` with a
deploy key that can write only to this repo.

Paper trading only. Nothing here is investment advice.
