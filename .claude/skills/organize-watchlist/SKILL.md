---
name: organize-watchlist
description: "Add today's 1-month movers to the TradingView watchlist \"Themes\", regroup the whole list into one section per sub-theme ranked by weekly performance, then rebuild the custom watchlists Leaders, Mid and Laggers from the EMA 9/21/50 of every Themes ticker not flagged red. Screen: price × volume > $100M, ADR ≥ 3.5%, 1-month return ≥ 20%. Never removes a ticker from Themes. Uses the TradingView MCP and the repo's sub-theme tags. Use for the organize-watchlist routine, or when the user asks to organize, regroup, refresh or add movers to the Themes watchlist, or to rebuild Leaders, Mid and Laggers."
---

# Organize the Themes watchlist

The TradingView MCP has a daily limit of about 50 calls, which the EP Scan and Theme Watchlist routines share. A run takes 7 to 11 calls: 1 read, 1 screen, 1 name screen, 1 batch lookup, and up to 8 writes (2 for Themes, 2 for each of Leaders, Mid and Laggers). Do not read a watchlist again to check a write: each add call returns the new list.

Work in a scratch folder (`W=$(mktemp -d)`). Run the planner with `python3` (it needs only the standard library); locally `uv run python` also works. Save each MCP response to a file in `$W` exactly as returned, because the planner reads the raw shapes. When a tool result says the output was saved to a file, copy that file.

## Rules

- Never remove a ticker from "Themes". The user removes names by hand. The only Themes entries this skill may remove are `###` section headers that no longer have a section.
- The only lists this skill changes are "Themes" and the **custom** watchlists named Leaders, Mid and Laggers. The user's color flags have the same names; the MCP cannot write them, and the planner never targets them. Never delete a watchlist.
- A Themes ticker on the red color list (the user's "Focus" flag) stays on Themes and goes to none of Leaders, Mid or Laggers.
- The sections are the repo's sub-theme tags (`data/ticker_themes.json`), one section per full tag path, named `###` + the path in capitals. A ticker goes in the section of its first (primary) tag.

## 1. Read the lists (1 call)

Call `mcp-watchlist-list-watchlists`. The one response holds every list with its symbols: Themes (id `356813561`), the red color list, and the custom Leaders, Mid and Laggers lists. Save it as `$W/lists.json`. It is also the backup: if a later write fails, report the old symbols of the list that failed so the user can restore it.

## 2. Screen (1 call, 2 if truncated)

Call `mcp-tv-run-screener` with:

```json
{"market": "america",
 "filters": {"Perf.1M": [20, null], "volume": [200000, null], "type": "stock", "is_primary": true},
 "columns": ["close", "volume", "ADR", "Perf.1M", "Perf.W", "EMA9", "EMA21", "EMA50"],
 "sort_by": "Perf.1M", "sort_order": "desc", "limit": 1000}
```

- If the response hint says any filter or column was dropped, stop and report it. A dropped filter still returns rows, so the hint is the only sign.
- The volume floor only keeps the result under the row limit. A stock under 200,000 shares needs a price above $500 to trade $100M in a day.
- Save the response as `$W/screen.json`.
- If `totalCount` is larger than the rows returned, call again with `"Perf.1M": [20, <lowest Perf.1M returned>]`, save it as `$W/screen2.json`, and pass it to the planner with a second `--screen`.

The planner applies the user's filters to the rows: close × volume > $100M, ADR ≥ 3.5% of the close (TradingView's `ADR` column is in price units), and 1-month return ≥ 20%. After the close, TradingView's volume, close and returns include after-hours trades, so close × volume runs slightly high.

## 3. Plan

```bash
python3 tools/organize_watchlist.py --lists $W/lists.json --screen $W/screen.json --out $W/plan.json
```

The exit code says what the planner still needs. Supply it and run the same command again with the new options added.

- **3, data missing.** It prints `columns`, the `symbols` that lack a 5-session return or EMAs, and `names`, the US tickers among them.
  - First pass only: if `names` is not empty, answer them all with one `mcp-tv-run-screener` call: `{"market": "america", "filters": {"name": <names>}, "columns": ["name", "description", "Perf.W", "EMA9", "EMA21", "EMA50"], "limit": 1000}`. The name filter matches the ticker on any US exchange, ETFs included, so on 2026-12-19 this one call answered all 368 US tickers on Themes. The `name` and `description` columns are not used: they make the response long enough that the harness saves it to a file, which you copy to `$W/names.json`. Add `--batch $W/names.json`.
  - Later passes: call `mcp-tv-get-symbol-data-batch` with `columns` for the `symbols` still listed (crypto pairs and foreign listings, about 6), at most 50 symbols a call. Save each response and add `--batch <file>` for each.
  - If a response comes back inline, too long to copy, write only what the planner reads: `{"EXCHANGE:TICKER": [Perf.W, EMA9, EMA21, EMA50]}`, with full precision and `null` for an empty value.
- **4, sections missing.** It prints new symbols that have no tag. Choose the closest existing sub-theme for each by what the company sells (search the web if you do not know it), and write `$W/assign.json` as `{"EXCHANGE:TICKER": "Sub-theme / Path"}`. Prefer a section already on the list. Add `--assign $W/assign.json`. Untagged symbols already on the list keep the section they are in, so this only comes up for new ones.
- **5, screen column missing.** Stop and report which column the screen did not return.
- **6, list missing.** Stop and report it: the response has no Themes list or no red color list.
- **0, done.** `$W/plan.json` holds the plan.

How the planner orders Themes, so you can explain it:

- Sections rank by the median 5-session return of their tagged tickers, best first. A section with no tagged ticker uses all its tickers.
- Inside a section, tickers sort by 5-session return, best first, with untagged tickers after the tagged ones.
- Returns come from the dashboard's `docs/data/theme_map.json` (regular-session closes, dated `theme_map_date`), and from TradingView's `Perf.W` for symbols the dashboard does not cover.

How it fills `plan.flags`, from TradingView's EMA 9, 21 and 50 of every Themes ticker not in `plan.red`:

- Leaders: EMA9 > EMA21 > EMA50.
- Mid: EMA9 > EMA21 and EMA21 < EMA50.
- Laggers: EMA9 < EMA21 < EMA50.
- A ticker that fits none (EMA9 under EMA21 over EMA50, or a tie) is in `plan.unflagged`; one without EMAs is in `plan.no_ema`. Neither goes to a list.
- Each list keeps the Themes order. `remove` holds every symbol now on that list that does not belong there, so remove and add together give the same result as emptying the list and filling it again.

## 4. Write Themes (1 call, 2 if headers go)

1. If `plan.remove` is not empty, call `mcp-watchlist-remove-from-watchlist` on Themes with exactly those `###` entries. Check that each one starts with `###` first.
2. Call `mcp-watchlist-add-to-watchlist` with `plan.symbols` in one call. Adding a symbol that is already on the list moves it to the end, so sending the full list in order sets the whole order.
3. Compare the symbols in the add response with `plan.symbols`.
4. If the add call fails, retry once in chunks of 100, in order. If the list still does not match, report the old Themes symbols from `$W/lists.json` so the user can restore it, and do not go on to step 5.

## 5. Write Leaders, Mid and Laggers (up to 2 calls each)

For each of `plan.flags.Leaders`, `.Mid` and `.Laggers`:

- If `id` is null, the custom list does not exist yet: call `mcp-watchlist-create-watchlist` with its name and `symbols`. That is the only call for it.
- Otherwise, if `remove` is not empty, call `mcp-watchlist-remove-from-watchlist` with that list's `id` and `remove`. Then, if `symbols` is not empty, call `mcp-watchlist-add-to-watchlist` with that `id` and `symbols`, and check that the response lists exactly `symbols`, in order.

Check before each call that the id is not the id of a color list in `$W/lists.json`.

## 6. Report

- The tickers added to Themes, each with its 1-month return, traded value in $M and ADR %.
- The top five sections with their median 5-session return, and the bottom one.
- Any sections created or headers removed, and any untagged ticker you placed by judgment.
- The count in Leaders, Mid and Laggers, the number of red tickers skipped, and the tickers in `unflagged` and `no_ema`.
- The date of the dashboard returns (`theme_map_date`) and the number of MCP calls used.
