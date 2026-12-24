"""Plan the TradingView "Themes" watchlist and the Leaders, Mid and Laggers lists built from it.

The organize-watchlist skill passes in the TradingView MCP responses. The plan adds the day's 1-month movers
to Themes, regroups Themes by sub-theme, and sorts every Themes ticker that is not on the red color list into
Leaders, Mid or Laggers by its EMA 9/21/50. It never drops a symbol from Themes, because the user removes
names there by hand. Leaders, Mid and Laggers are rebuilt from scratch each run.

Exit codes tell the caller what it still has to supply:
  0  plan written to --out
  3  symbols with no 5-session return or no EMAs: fetch BATCH_COLUMNS for them and rerun with --batch
     ("names" lists the US tickers among them, which one screener call can answer)
  4  untagged symbols with no section: choose one for each and rerun with --assign
  5  the screen rows lack a column the plan needs; nothing was planned
  6  the list_watchlists response has no Themes list or no red color list; nothing was planned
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

THEMES_ID = 356813561
FLAG_LISTS = ("Leaders", "Mid", "Laggers")
BATCH_COLUMNS = ["Perf.W", "EMA9", "EMA21", "EMA50"]

# Repo tags cover US listings only, so a crypto pair or a Korean listing that shares a ticker
# with a US stock must not pick up that stock's tag.
TAGGED_EXCHANGES = {"NASDAQ", "NYSE", "AMEX", "CBOE"}
# Exchanges the "america" screener covers, so a name filter there answers up to 1000 symbols in one call.
SCREEN_EXCHANGES = TAGGED_EXCHANGES | {"OTC"}


def header(path):
    return path if path.startswith("###") else "###" + path.upper()


def ticker(symbol):
    return symbol.split(":", 1)[-1]


def find_lists(payload):
    """Themes, the red color list and the custom Leaders/Mid/Laggers lists from a list_watchlists response.

    The color flags share the names Leaders, Mid and Laggers but the MCP cannot write them, so only the
    custom lists of those names are targets. A flag list that does not exist yet maps to None.
    """
    lists = payload["watchlists"] if isinstance(payload, dict) else payload
    themes = (next((w for w in lists if w["id"] == THEMES_ID), None)
              or next((w for w in lists if w["name"] == "Themes" and w.get("type") == "custom"), None))
    red = next((w for w in lists if w.get("type") == "colored" and w.get("color") == "red"), None)
    flags = {name: next((w for w in lists if w["name"] == name and w.get("type") == "custom"), None)
             for name in FLAG_LISTS}
    return themes, red, flags


def _records(payload):
    """Rows from a run_screener or get_symbol_data_batch response, or a plain list, as (symbol, fields).

    run_screener nests its rows ({"data": {"rows": [...]}}); get_symbol_data_batch keys them by symbol
    ({"data": {symbol: {...}}}).
    """
    while isinstance(payload, dict):
        key = next((k for k in ("data", "rows", "results") if k in payload), None)
        if key is None:
            break
        payload = payload[key]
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


def _emas(fields):
    return {"ema9": _num(fields, "EMA9"), "ema21": _num(fields, "EMA21"), "ema50": _num(fields, "EMA50")}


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
            **_emas(f),
        })
    return rows


def batch_rows(payload):
    """{symbol: {"perf_w", "ema9", "ema21", "ema50"}} from a get_symbol_data_batch or run_screener response.

    Also reads {symbol: [Perf.W, EMA9, EMA21, EMA50]}, the short form a caller writes by hand when a response
    is too long to copy whole.
    """
    out = {}
    for symbol, f in _records(payload):
        if isinstance(f, list):
            f = dict(zip(BATCH_COLUMNS, f))
        out[symbol] = {"perf_w": _num(f, "Perf.W", "perf_w"), **_emas(f)}
    return out


def passes_screen(row):
    if None in (row["close"], row["volume"], row["adr_pct"], row["perf_1m"]):
        return False
    return (row["close"] * row["volume"] > MIN_TRADED_USD
            and row["adr_pct"] >= MIN_ADR_PCT
            and row["perf_1m"] >= MIN_PERF_1M_PCT)


def ema_flag(ema9, ema21, ema50):
    """The user's rules. A ticker that fits none of them (EMA9 under EMA21 over EMA50, or a tie) gets no list."""
    if ema9 > ema21 > ema50:
        return "Leaders"
    if ema9 > ema21 and ema21 < ema50:
        return "Mid"
    if ema9 < ema21 < ema50:
        return "Laggers"
    return None


def plan(lists, screen, tags, theme_map, batch=None, assign=None):
    """Return {"status", ...}. status "ok" carries the ordered Themes list in "symbols" and the flag lists in "flags"."""
    batch = batch or {}
    assign = {s: header(p) for s, p in (assign or {}).items()}

    themes, red, flag_lists = find_lists(lists)
    if themes is None or red is None:
        return {"status": "lists_missing", "lists": [n for n, w in (("Themes", themes), ("red", red)) if w is None]}
    symbols = themes["symbols"]
    red_symbols = set(red["symbols"])

    needed = ("close", "volume", "adr_pct", "perf_1m", "ema9", "ema21", "ema50")
    missing = [k for k in needed if screen and all(r[k] is None for r in screen)]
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
    # A symbol TradingView answered counts as fetched even with empty values, so a rerun cannot ask again.
    emas = {r["symbol"]: (r["ema9"], r["ema21"], r["ema50"]) for r in screen}
    emas.update({s: (f["ema9"], f["ema21"], f["ema50"]) for s, f in batch.items()})

    need_batch, unassigned = [], []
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
            m["ret"] = screen_perf.get(s, batch.get(s, {}).get("perf_w"))
        if (m["ret"] is None or (s not in red_symbols and s not in emas)) and s not in batch:
            need_batch.append(s)

    if unassigned:
        return {"status": "unassigned", "symbols": unassigned}
    if need_batch:
        names = [ticker(s) for s in need_batch if s.split(":", 1)[0] in SCREEN_EXCHANGES]
        return {"status": "need_batch", "columns": BATCH_COLUMNS, "symbols": need_batch, "names": names}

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

    flagged = {name: [] for name in FLAG_LISTS}
    unflagged, no_ema = [], []
    for s in ordered:
        if s.startswith("###") or s in red_symbols:
            continue
        values = emas[s]
        if None in values:
            no_ema.append(s)
        elif (flag := ema_flag(*values)) is None:
            unflagged.append(s)
        else:
            flagged[flag].append(s)

    flags = {}
    for name in FLAG_LISTS:
        wl = flag_lists[name]
        keep = set(flagged[name])
        flags[name] = {
            "id": wl["id"] if wl else None,
            "remove": [s for s in (wl["symbols"] if wl else []) if s not in keep],
            "symbols": flagged[name],
        }

    return {
        "status": "ok",
        "remove": [h for h in dict.fromkeys(old_headers) if h not in sections],
        "symbols": ordered,
        "added": [{k: r[k] for k in ("symbol", "close", "volume", "adr_pct", "perf_1m", "perf_w")} for r in added],
        "sections": [{"header": name, "median_r5_pct": median, "symbols": [m["symbol"] for m in mem]}
                     for *_, name, median, mem in ranked],
        "theme_map_date": theme_map.get("report_date"),
        "flags": flags,
        "red": [s for s in ordered if s in red_symbols],
        "unflagged": unflagged,
        "no_ema": no_ema,
    }


def _load(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--lists", required=True, help="list_watchlists response")
    p.add_argument("--screen", required=True, action="append", help="run_screener response, or a JSON list of rows")
    p.add_argument("--batch", action="append", default=[], help="get_symbol_data_batch response with BATCH_COLUMNS")
    p.add_argument("--assign", help='JSON {"EXCHANGE:TICKER": "sub-theme path or ###HEADER"} for untagged symbols')
    p.add_argument("--tags", default=ROOT / "data" / "ticker_themes.json")
    p.add_argument("--theme-map", default=ROOT / "docs" / "data" / "theme_map.json")
    p.add_argument("--out", required=True)
    args = p.parse_args(argv)

    batch = {}
    for path in args.batch:
        batch.update(batch_rows(_load(path)))
    result = plan(
        _load(args.lists), [r for path in args.screen for r in screen_rows(_load(path))],
        _load(args.tags), _load(args.theme_map), batch=batch,
        assign=_load(args.assign) if args.assign else None,
    )
    Path(args.out).write_text(json.dumps(result, indent=1), encoding="utf-8")
    if result["status"] == "ok":
        counts = ", ".join(f"{name} {len(f['symbols'])}" for name, f in result["flags"].items())
        print(f"{len(result['added'])} added, {len(result['sections'])} sections, "
              f"{len(result['symbols'])} entries, {len(result['remove'])} headers to remove; "
              f"returns as of {result['theme_map_date']}; {counts}, {len(result['red'])} red skipped, "
              f"{len(result['unflagged'])} fit no rule, {len(result['no_ema'])} without EMAs")
        return 0
    print(json.dumps(result))
    return {"need_batch": 3, "unassigned": 4, "screen_columns_missing": 5, "lists_missing": 6}[result["status"]]


if __name__ == "__main__":
    sys.exit(main())
