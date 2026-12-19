---
name: organize-watchlist
description: "Add today's 1-month movers to the TradingView watchlist \"Themes\" and regroup the whole list into one section per sub-theme, ranked by weekly performance. Screen: price × volume > $100M, ADR ≥ 3.5%, 1-month return ≥ 20%. Adds only, never removes a ticker. Uses the TradingView MCP and the repo's sub-theme tags, in about 5 to 7 MCP calls. Use for the organize-watchlist routine, or when the user asks to organize, regroup, refresh or add movers to the Themes watchlist."
---

# Organize the Themes watchlist

The TradingView MCP has a daily limit of about 50 calls, which the EP Scan and Theme Watchlist routines share. A run of this skill should use 5 to 7. The steps below are designed for that: one read, one screen, one or two return lookups, and one write. Do not read the watchlist again to check a write: the add call returns the new list.

Work in a scratch folder (`W=$(mktemp -d)`). Run the planner with `python3` (it needs only the standard library); locally `uv run python` also works. Save each MCP response to a file in `$W` exactly as returned, because the planner reads the raw shapes.

## Rules

- Never remove a ticker from "Themes". The user removes names by hand. The only entries this skill may remove are `###` section headers that no longer have a section.
- Change no watchlist other than "Themes", and never delete a watchlist.
- The sections are the repo's sub-theme tags (`data/ticker_themes.json`), one section per full tag path, named `###` + the path in capitals. A ticker goes in the section of its first (primary) tag.

## 1. Read the list (1 call)

Call `mcp-watchlist-get-watchlist` with id `356813561`. If that id is not found, find the list named exactly "Themes" with `mcp-watchlist-list-watchlists`. Save the response as `$W/watchlist.json`. It is also the backup: if a later write fails, report its symbols so the user can restore the list.

## 2. Screen (1 call, 2 if truncated)

Call `mcp-tv-run-screener` with:

```json
{"market": "america",
 "filters": {"Perf.1M": [20, null], "volume": [200000, null], "type": "stock", "is_primary": true},
 "columns": ["close", "volume", "ADR", "Perf.1M", "Perf.W"],
 "sort_by": "Perf.1M", "sort_order": "desc", "limit": 1000}
```

- If the response hint says any filter or column was dropped, stop and report it. A dropped filter still returns rows, so the hint is the only sign.
- The volume floor only keeps the result under the row limit. A stock under 200,000 shares needs a price above $500 to trade $100M in a day.
- Save the response as `$W/screen.json`.
- If `totalCount` is larger than the rows returned, call again with `"Perf.1M": [20, <lowest Perf.1M returned>]`, save it as `$W/screen2.json`, and pass it to the planner with a second `--screen`.

The planner applies the user's filters to the rows: close × volume > $100M, ADR ≥ 3.5% of the close (TradingView's `ADR` column is in price units), and 1-month return ≥ 20%. After the close, TradingView's volume, close and returns include after-hours trades, so close × volume runs slightly high.

## 3. Plan

```bash
python3 tools/organize_watchlist.py --watchlist $W/watchlist.json --screen $W/screen.json --out $W/plan.json
```

The exit code says what the planner still needs. Supply it and run the same command again with the new options added.

- **3, returns missing.** It prints the symbols that have no 5-session return in the dashboard (untagged names, ETFs, crypto, thin stocks). Call `mcp-tv-get-symbol-data-batch` with `"columns": ["Perf.W"]` for them, at most 50 symbols a call, save each response, and add `--perf <file>` for each.
- **4, sections missing.** It prints new symbols that have no tag. Choose the closest existing sub-theme for each by what the company sells (search the web if you do not know it), and write `$W/assign.json` as `{"EXCHANGE:TICKER": "Sub-theme / Path"}`. Prefer a section already on the list. Add `--assign $W/assign.json`. Untagged symbols already on the list keep the section they are in, so this only comes up for new ones.
- **5, screen column missing.** Stop and report which column the screen did not return.
- **0, done.** `$W/plan.json` holds the plan.

How the planner orders the list, so you can explain it:

- Sections rank by the median 5-session return of their tagged tickers, best first. A section with no tagged ticker uses all its tickers.
- Inside a section, tickers sort by 5-session return, best first, with untagged tickers after the tagged ones.
- Returns come from the dashboard's `docs/data/theme_map.json` (regular-session closes, dated `theme_map_date`), and from TradingView's `Perf.W` for symbols the dashboard does not cover.

## 4. Write (1 call, 2 if headers go)

1. If `plan.remove` is not empty, call `mcp-watchlist-remove-from-watchlist` with exactly those `###` entries. Check that each one starts with `###` first.
2. Call `mcp-watchlist-add-to-watchlist` with `plan.symbols` in one call. Adding a symbol that is already on the list moves it to the end, so sending the full list in order sets the whole order.
3. Compare the symbols in the add response with `plan.symbols`. If the response does not include the list, call `mcp-watchlist-get-watchlist` once.
4. If the add call fails, retry once in chunks of 100, in order. If the list still does not match, report the symbols from `$W/watchlist.json` so the user can restore it.

## 5. Report

- The tickers added, each with its 1-month return, traded value in $M and ADR %.
- The top five sections with their median 5-session return, and the bottom one.
- Any sections created or headers removed, and any untagged ticker you placed by judgment.
- The date of the dashboard returns (`theme_map_date`) and the number of MCP calls used.
