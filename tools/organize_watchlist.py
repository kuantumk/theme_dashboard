"""Plan the TradingView "Themes" watchlist: add the day's 1-month movers, then regroup every symbol by sub-theme.

The organize-watchlist skill passes in the TradingView MCP responses and sends the planned order back with
one add call. The plan never drops a symbol already on the list, because the user removes names by hand.

Exit codes tell the caller what it still has to supply:
  0  plan written to --out
  3  symbols with no 5-session return: fetch Perf.W for them and rerun with --perf
  4  untagged symbols with no section: choose one for each and rerun with --assign
  5  the screen rows lack a column the filters need; nothing was planned
"""
import argparse
import json
import statistics
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

MIN_TRADED_USD = 100e6
MIN_ADR_PCT = 3.5
MIN_PERF_1M_PCT = 20.0

# Repo tags cover US listings only, so a crypto pair or a Korean listing that shares a ticker
# with a US stock must not pick up that stock's tag.
TAGGED_EXCHANGES = {"NASDAQ", "NYSE", "AMEX", "CBOE"}


def header(path):
    return path if path.startswith("###") else "###" + path.upper()


def ticker(symbol):
    return symbol.split(":", 1)[-1]


def watchlist_symbols(payload):
    if isinstance(payload, list):
        return payload
    if "watchlist" in payload:
        payload = payload["watchlist"]
    return payload["symbols"]


def _records(payload):
    """Rows from a run_screener or get_symbol_data_batch response, or a plain list, as (symbol, fields)."""
    if isinstance(payload, dict):
        for key in ("data", "rows", "results"):
            if key in payload:
                payload = payload[key]
                break
    if isinstance(payload, dict):
        return list(payload.items())
    out = []
    for row in payload:
        symbol = row.get("symbol") or row.get("ticker")
        if symbol and ":" not in symbol and row.get("exchange"):
            symbol = f"{row['exchange']}:{symbol}"
        out.append((symbol, row))
    return out


def _num(fields, *names):
    for name in names:
        value = fields.get(name)
        if isinstance(value, (int, float)):
            return float(value)
    return None


def screen_rows(payload):
    rows = []
    for symbol, f in _records(payload):
        close = _num(f, "close")
        adr_pct = _num(f, "adr_pct")
        adr = _num(f, "ADR")
        if adr_pct is None and adr is not None and close:
            adr_pct = adr / close * 100   # TradingView's ADR column is in price units
        rows.append({
            "symbol": symbol,
            "close": close,
            "volume": _num(f, "volume"),
            "adr_pct": adr_pct,
            "perf_1m": _num(f, "perf_1m", "Perf.1M"),
            "perf_w": _num(f, "perf_w", "Perf.W"),
        })
    return rows


def passes_screen(row):
    if None in (row["close"], row["volume"], row["adr_pct"], row["perf_1m"]):
        return False
    return (row["close"] * row["volume"] > MIN_TRADED_USD
            and row["adr_pct"] >= MIN_ADR_PCT
            and row["perf_1m"] >= MIN_PERF_1M_PCT)


def plan(symbols, screen, tags, theme_map, perf=None, assign=None):
    """Return {"status", ...}. status "ok" carries the full ordered symbol list in "symbols"."""
    perf = perf or {}
    assign = {s: header(p) for s, p in (assign or {}).items()}

    missing = [k for k in ("close", "volume", "adr_pct", "perf_1m") if screen and all(r[k] is None for r in screen)]
    if missing:
        return {"status": "screen_columns_missing", "columns": missing}

    # Percent everywhere: the dashboard publishes r5 as a fraction, TradingView's Perf.W as a percent.
    fields = theme_map["stocks"]["fields"]
    r5_at = fields.index("r5")
    returns = {t: row[r5_at] * 100 for t, row in theme_map["stocks"]["rows"].items() if row[r5_at] is not None}

    members, current_header, position = {}, None, 0
    for s in symbols:
        if s.startswith("###"):
            current_header = s
            continue
        members[s] = {"symbol": s, "pos": position, "was_under": current_header, "new": False}
        position += 1

    added = []
    for row in screen:
        if passes_screen(row) and row["symbol"] not in members:
            members[row["symbol"]] = {"symbol": row["symbol"], "pos": position, "was_under": None, "new": True}
            position += 1
            added.append(row)
    screen_perf = {r["symbol"]: r["perf_w"] for r in screen if r["perf_w"] is not None}

    need_perf, unassigned = [], []
    for m in members.values():
        s = m["symbol"]
        exchange = s.split(":", 1)[0] if ":" in s else ""
        paths = tags.get(ticker(s)) if exchange in TAGGED_EXCHANGES else None
        m["tagged"] = bool(paths)
        m["section"] = header(paths[0]) if paths else assign.get(s) or m["was_under"]
        if m["section"] is None:
            unassigned.append(s)
        m["ret"] = (returns.get(ticker(s)) if m["tagged"] else None)
        if m["ret"] is None:
            m["ret"] = screen_perf.get(s, perf.get(s))
        if m["ret"] is None and s not in perf:
            need_perf.append(s)

    if unassigned:
        return {"status": "unassigned", "symbols": unassigned}
    if need_perf:
        return {"status": "need_perf", "symbols": need_perf}

    sections = {}
    for m in sorted(members.values(), key=lambda m: m["pos"]):
        sections.setdefault(m["section"], []).append(m)

    ranked = []
    for order, (name, mem) in enumerate(sections.items()):
        basis = [m["ret"] for m in mem if m["tagged"] and m["ret"] is not None]
        basis = basis or [m["ret"] for m in mem if m["ret"] is not None]
        median = statistics.median(basis) if basis else None
        mem.sort(key=lambda m: (not m["tagged"], m["ret"] is None, -(m["ret"] or 0.0), m["pos"]))
        ranked.append((median is None, -(median or 0.0), order, name, median, mem))
    ranked.sort()

    ordered = []
    for *_, name, _, mem in ranked:
        ordered.append(name)
        ordered.extend(m["symbol"] for m in mem)

    old_headers = [s for s in symbols if s.startswith("###")]
    kept = {s for s in symbols if not s.startswith("###")}
    assert kept <= set(ordered), "a symbol already on the list would be dropped"
    assert len(ordered) == len(set(ordered)), "a symbol appears twice"

    return {
        "status": "ok",
        "remove": [h for h in dict.fromkeys(old_headers) if h not in sections],
        "symbols": ordered,
        "added": [{k: r[k] for k in ("symbol", "close", "volume", "adr_pct", "perf_1m", "perf_w")} for r in added],
        "sections": [{"header": name, "median_r5_pct": median, "symbols": [m["symbol"] for m in mem]}
                     for *_, name, median, mem in ranked],
        "theme_map_date": theme_map.get("report_date"),
    }


def _load(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--watchlist", required=True, help="get_watchlist response, or a JSON list of symbols")
    p.add_argument("--screen", required=True, action="append", help="run_screener response, or a JSON list of rows")
    p.add_argument("--perf", action="append", default=[], help="get_symbol_data_batch response with Perf.W")
    p.add_argument("--assign", help='JSON {"EXCHANGE:TICKER": "sub-theme path or ###HEADER"} for untagged symbols')
    p.add_argument("--tags", default=ROOT / "data" / "ticker_themes.json")
    p.add_argument("--theme-map", default=ROOT / "docs" / "data" / "theme_map.json")
    p.add_argument("--out", required=True)
    args = p.parse_args(argv)

    # A symbol TradingView answered without a return still counts as fetched, so a rerun cannot ask again.
    perf = {symbol: _num(f, "Perf.W", "perf_w") for path in args.perf for symbol, f in _records(_load(path))}
    result = plan(
        watchlist_symbols(_load(args.watchlist)), [r for path in args.screen for r in screen_rows(_load(path))],
        _load(args.tags),
        _load(args.theme_map), perf=perf, assign=_load(args.assign) if args.assign else None,
    )
    Path(args.out).write_text(json.dumps(result, indent=1), encoding="utf-8")
    if result["status"] == "ok":
        print(f"{len(result['added'])} added, {len(result['sections'])} sections, "
              f"{len(result['symbols'])} entries, {len(result['remove'])} headers to remove; "
              f"returns as of {result['theme_map_date']}")
        return 0
    print(json.dumps(result))
    return {"need_perf": 3, "unassigned": 4, "screen_columns_missing": 5}[result["status"]]


if __name__ == "__main__":
    sys.exit(main())
