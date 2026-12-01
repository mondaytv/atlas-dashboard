"""Daily prices for the ETFs of the personal plan (public data only).

Runs in this public repository, so it uses no private Actions minutes.
Writes plan-prices.json; the page keeps every personal amount in the
viewer's own browser and never sends it anywhere.
"""
import argparse
import json
import math
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

# Example UCITS ETFs per asset class. Candidates are tried in order; the
# first one that returns daily EUR prices is used.
ASSETS = {
    "monetario": {
        "name": "Xtrackers II EUR Overnight Rate Swap UCITS ETF 1C",
        "short": "Liquidità (ETF monetario)",
        "isin": "LU0290358497",
        "candidates": ["XEON.MI", "XEON.DE"],
    },
    "obbligazioni": {
        "name": "iShares € Govt Bond 1-3yr UCITS ETF",
        "short": "Titoli di Stato euro 1-3 anni",
        "isin": "IE00B14X4Q57",
        "candidates": ["IBGS.MI", "IBGS.AS"],
    },
    "azioni": {
        "name": "Vanguard FTSE All-World UCITS ETF (USD) Accumulating",
        "short": "Azioni di tutto il mondo",
        "isin": "IE00BK5BQT80",
        "candidates": ["VWCE.MI", "VWCE.DE"],
    },
}
CHART = "https://query1.finance.yahoo.com/v8/finance/chart/{}"


def daily(symbol):
    url = CHART.format(urllib.parse.quote(symbol)) + "?" + urllib.parse.urlencode({"range": "1y", "interval": "1d"})
    request = urllib.request.Request(url, headers={"User-Agent": "ATLAS-Plan-Prices/1", "Accept": "application/json"})
    with urllib.request.urlopen(request, timeout=20) as response:
        result = json.load(response)["chart"]["result"][0]
    currency = result.get("meta", {}).get("currency")
    closes = result["indicators"]["quote"][0]["close"]
    rows = [(datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%d"), float(c))
            for ts, c in zip(result.get("timestamp") or [], closes) if c is not None and c > 0 and math.isfinite(c)]
    if currency != "EUR":
        raise ValueError(f"{symbol} trades in {currency}, not EUR")
    gaps = sorted((datetime.fromisoformat(b[0]) - datetime.fromisoformat(a[0])).days for a, b in zip(rows, rows[1:]))
    if len(rows) < 120 or gaps[len(gaps) // 2] > 4:
        raise ValueError(f"{symbol}: {len(rows)} rows, not a daily series")
    return rows


def summarize(key, spec):
    errors = []
    for symbol in spec["candidates"]:
        try:
            rows = daily(symbol)
        except Exception as error:  # report every candidate, then try the next one
            errors.append(f"{symbol}: {type(error).__name__}: {error}")
            continue
        price, date = rows[-1][1], rows[-1][0]
        def back(days):
            target = datetime.fromisoformat(date).toordinal() - days
            older = [c for d, c in rows if datetime.fromisoformat(d).toordinal() <= target]
            return (price / older[-1] - 1) * 100 if older else None
        peak, worst = rows[0][1], 0.0
        for _, close in rows:
            peak = max(peak, close)
            worst = max(worst, (peak - close) / peak * 100)
        weekly = rows[::5] + ([rows[-1]] if (len(rows) - 1) % 5 else [])
        return {"key": key, "name": spec["name"], "short": spec["short"], "isin": spec["isin"], "symbol": symbol,
                "currency": "EUR", "price": round(price, 4), "date": date,
                "return_1m_pct": back(30), "return_1y_pct": (price / rows[0][1] - 1) * 100,
                "return_1y_from": rows[0][0], "max_drawdown_1y_pct": worst,
                "history": [[d, round(c, 4)] for d, c in weekly], "errors": errors}
    return {"key": key, "name": spec["name"], "short": spec["short"], "isin": spec["isin"], "symbol": None,
            "price": None, "errors": errors}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    assets = {key: summarize(key, spec) for key, spec in ASSETS.items()}
    payload = {"version": "atlas-plan-prices-v1", "generated_at": datetime.now(timezone.utc).isoformat(),
               "source": "Yahoo Finance public chart feed", "assets": assets}
    previous = {}
    if args.output.exists():
        try:
            previous = json.loads(args.output.read_text(encoding="utf-8")).get("assets", {})
        except ValueError:
            previous = {}
    for key, row in assets.items():  # keep the last good price rather than showing nothing
        if row.get("price") is None and previous.get(key, {}).get("price") is not None:
            assets[key] = {**previous[key], "stale": True, "errors": row["errors"]}
    args.output.write_text(json.dumps(payload, indent=2, ensure_ascii=False, allow_nan=False) + "\n", encoding="utf-8")
    for key, row in assets.items():
        print(f"{key:13} {row.get('symbol')!s:9} {row.get('price')!s:>10} {row.get('date')!s:11} "
              f"1y {row.get('return_1y_pct')} dd {row.get('max_drawdown_1y_pct')} errors={row.get('errors')}")
    if not any(row.get("price") is not None for row in assets.values()):
        raise SystemExit("No plan price available")


if __name__ == "__main__":
    main()
