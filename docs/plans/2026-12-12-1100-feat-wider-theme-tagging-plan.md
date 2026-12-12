# Wider Theme Tagging Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Tag each stock into every sub-theme the market trades it on, and split themes into finer sub-themes, so the Themes tab's map approaches the external map the user follows.

**Architecture:** The tag file keeps one ordered path list per ticker: the first path is the main narrative, the rest are cross-listings. The Themes and Themes Tickers tabs read every path; every table tab reads only the first. The retag CLI drops its 3-path cut, takes one reason per new link and gains a batch mode; the audit warns above 6 paths and checks sub-theme size against 5–40. The taxonomy and the tags are then rebuilt one L1 at a time.

**Tech Stack:** Python 3.11, pandas, unittest, the retag CLI, the `audit-theme-tags` skill, the IBKR theme tools (`search_investment_topics`, `get_theme_details`, `get_company_themes`).

**Spec:** the design the user approved in this session on 2026-12-12, restated here as Decisions.

## Decisions

1. **Membership rule.** A stock joins every sub-theme that the market trades it on. Each link needs a one-line reason of one of three kinds: a material product line, a disclosed strategic stake (HON holds 48% of Quantinuum), or the stock's core narrative. This replaces the 1–3 path cap, the "distinct material revenue line" rule and the padding ban in the audit skill.
2. **The first path is the main narrative.** The others are cross-listings.
3. **Soft cap of 6 paths.** The CLI accepts more; the audit reports any ticker above 6. The user set 6 "as a start", to be re-evaluated after the comparison in Task 7.
4. **Readers.** The Themes tab (theme map) and the Themes Tickers tab (radar) read every path. VARS, Momentum, Volume, SI, Trending, the five zone-map cluster lists (including Theme Viz and ETF Viz) and the daily report read only the first path.
5. **Finer sub-themes.** About 400–500 sub-themes in all, each a narrative traders buy and sell together (not an industry code), holding 5–40 stocks that trade $5M a day. Example, Quantum Computing: Processing Hardware, Components & Materials, Software & Algorithms, Quantum-as-a-Service, Post-Quantum Cryptography, Sensing & Networking.
6. **Candidate sources.** IBKR's theme database, the co-movement shortlist in `data/tag_health.json`, and a web search that confirms each link.
7. **Process.** One L1 per commit, sequential (every L1 writes the same tag file).
8. **Liquidity floor.** Keep the theme map's $5M floor. Run the floor study again after the retag.
9. **Re-evaluation.** After the rebuild, build the 2026-11-30 map and compare it with the external map's measured figures (Task 7). The user decides the next step from that comparison.

## Global Constraints

- All tag writes go through the retag CLI (`python -m src.themes.retag`). No script writes `data/ticker_themes.json` directly.
- Valid paths only: `is_valid_tag` must pass; never a bare L1 whose L1 has children.
- `Singleton` stays a one-path tag only; a stock with any real theme carries no `Singleton` path.
- Commits carry tag files only for the rebuild tasks: `data/ticker_themes.json`, `data/theme_review_state.json`, `config/theme_taxonomy.yaml`. Never commit `docs/data/*.json`; run `git checkout -- docs/data/` after any local export.
- Prose (skill, CLAUDE.md, commit bodies) follows the user's ASD-STE100 rules: short sentences, active voice, one word per idea.
- Nothing is pushed or merged without the user's request.

## Review Focus

1. **A leaf renamed or split in the taxonomy while tags still hold the old path.** The audit must report `[BUG]` invalid paths; the batch file for that L1 must migrate every holder in the same commit. Pinned by Task 5's verification step (audit exit 0 before each commit).
2. **A batch with one bad entry.** Nothing may be written, not even the valid entries. Pinned by `test_a_batch_with_one_invalid_path_writes_nothing` (Task 1).
3. **A cross-listed stock on a table tab.** It must appear once, under its first path, on VARS, Momentum, Volume, SI, Trending, the zone-map clusters and the daily report. Pinned by Task 2's tests.
4. **A path dropped from a ticker.** Its link reason must go too, or the reasons file grows stale entries. Pinned by `test_dropping_a_path_drops_its_reason` (Task 1).
5. **The radar under wider membership.** Leaf breadth and L1 boosts rise; the radar acceptance episodes can move. Task 7 runs `tools/validate_radar.py` and reports the result rather than retuning anything.

---

### Task 1: Retag CLI — more paths, one reason per new link, batch mode

**Files:**
- Modify: `src/themes/retag.py`
- Test: `tests/test_retag.py`

**Interfaces:**
- Produces: CLI `--paths P1 P2 ... --reasons R1 R2 ...` (aligned with `--paths`), and `--batch FILE` where FILE is a JSON list of `{"ticker", "paths", "reasons", "reason"}`. `--batch` is mutually exclusive with `--ticker/--paths/--remove`.
- Produces: `data/theme_review_state.json` gains `link_reasons: {ticker: {path: {"reason": str, "at": iso}}}`.
- Produces: `apply_retags(entries: list[dict]) -> None` in `src/themes/retag.py`, the one write path both modes call.

- [ ] **Step 1: Write the failing tests** in `tests/test_retag.py` (patch `THEME_REVIEW_STATE_FILE`, `load_ticker_themes`, `save_ticker_themes` the way the existing tests do):
  - `test_more_than_three_paths_are_kept`: 7 valid paths in → all 7 saved, in order.
  - `test_a_new_link_needs_a_reason`: ticker holds `[A]`, call sets `[A, B]` with no `--reasons` → `SystemExit`, nothing saved.
  - `test_reasons_are_stored_per_link`: set `[A, B]` with reasons `["core", "stake in X"]` → `link_reasons[T][B]["reason"] == "stake in X"`.
  - `test_kept_links_need_no_new_reason`: ticker holds `[A]` with no stored reason; set `[A, B]` with reasons `["", "line Y"]` → saved; `A` has no `link_reasons` entry.
  - `test_dropping_a_path_drops_its_reason`: holds `[A, B]` with both reasons; set `[A]` → `B` gone from `link_reasons[T]`.
  - `test_a_batch_with_one_invalid_path_writes_nothing`: batch of 2 entries, second has an invalid path → `SystemExit`, tag file and review state unchanged.
  - `test_a_batch_logs_one_manual_retag_per_entry`.
- [ ] **Step 2: Run** `uv run python -m unittest tests.test_retag -v`. Expected: the 7 new tests FAIL.
- [ ] **Step 3: Implement.** Remove `[:3]`. `--reasons` must have the same length as `--paths` when given; an empty string is allowed only for a path the ticker already holds. `apply_retags` validates every entry first (paths, reasons, Singleton-alone rule), then writes the tag file once and the review state once. Update the module docstring and the `--paths` help text ("Provide one or more paths; the first is the main narrative").
- [ ] **Step 4: Run** `uv run python -m unittest tests.test_retag -v`. Expected: all PASS.
- [ ] **Step 5: Commit** `git commit -m "Let the retag CLI keep every path, with a reason per new link"` (files: the two above).

### Task 2: Table tabs read only the first path

**Files:**
- Modify: `src/themes/theme_registry.py` (new helper), `src/reporting/export_dashboard_data.py` (`_screener_theme_buckets`, the `_build_si_snapshot` call in `export_si`, the `build_etf_viz_snapshot` call, the `leaves_by_ticker` build in `_build_radar_snapshot`), `src/themes/analyze_theme_strength.py` (the `load_ticker_themes()` read at line ~188)
- Test: `tests/test_primary_paths.py` (new)

**Interfaces:**
- Produces: `primary_paths(ticker_themes: Mapping[str, Iterable[str] | None]) -> ThemeMap` in `src/themes/theme_registry.py`: `{ticker: [first path]}`, an empty or missing list stays empty.
- Consumes nothing from Task 1.

- [ ] **Step 1: Write the failing tests** in `tests/test_primary_paths.py`. Fixture tag map: `{"IBM": ["Software & Internet / BPO & IT Services", "Quantum Computing / Processing Hardware"]}` plus two other stocks per leaf as the builders need.
  - `test_primary_paths_keeps_the_first_path_only`.
  - `test_screener_buckets_place_a_cross_listed_stock_once` (patch `src.themes.theme_registry.load_ticker_themes`; IBM appears in exactly one bucket, its first path, and the returned tag map holds only the first path, so the zone map clusters it once).
  - `test_si_export_passes_first_paths` (patch `_build_si_snapshot` and the loaders `export_si` reads; assert the `ticker_themes` argument maps IBM to its first path only).
  - `test_theme_viz_clusters_a_stock_under_its_first_path` (`_build_radar_snapshot` on a fixture master parquet: the zone map's row for IBM names only its first path).
  - `test_etf_viz_reads_the_underlying_first_path` (`etf_leaves({"underlying": "IBM"}, primary_paths(tags))` → one path; and the export call site passes `primary_paths(load_ticker_themes())`).
  - `test_daily_report_themes_count_a_stock_once` (`analyze_theme_strength` buckets with the patched loader: IBM in one theme only).
- [ ] **Step 2: Run** `uv run python -m unittest tests.test_primary_paths -v`. Expected: FAIL (`primary_paths` missing).
- [ ] **Step 3: Implement** `primary_paths` and call it at each site above. The radar's own scoring (`l1_score.py`), `tag_health.py` and `theme_map.py` keep reading every path. Ruling recorded here: the tape-pressure app (`src/bidask/grouping.py`) keeps every path, because it groups by theme like the radar; its docstring already says a dual-role name belongs to both groups.
- [ ] **Step 4: Run** the new tests and the full suite: `uv run python -m unittest discover -s tests`. Expected: all PASS.
- [ ] **Step 5: Commit** `git commit -m "Read only a stock's first theme path on the table tabs"`.

### Task 3: Audit — 6-path warning, 5–40 sub-theme size, coverage summary

**Files:**
- Modify: `tools/audit_theme_tags.py`, `config/workflow_config.yaml` (`tag_health:` block), `src/themes/tag_health.py` only if it reads the changed keys
- Test: `tests/test_audit_theme_tags.py`

**Interfaces:**
- Produces: `SOFT_MAX_PATHS = 6`; `check_excessive_paths` flags `len(paths) > SOFT_MAX_PATHS` as `[WARN]`.
- Produces: `check_leaf_size` flags a leaf with `n > max_leaf_members` (40) or `n_liquid < MIN_LIQUID_MEMBERS` (5). Config: `max_leaf_members: 40`, `liquid_dollar_vol: 5000000` (the theme map's floor, so `n_liquid` counts what the map lists).
- Produces: `coverage_summary(themes: dict, health: dict | None) -> dict` with keys `links`, `paths_per_ticker` (histogram dict), `subthemes`, `subthemes_in_range` (5 ≤ n_liquid and n ≤ 40), `size_p10_p50_p90` (n_liquid). Printed as a `[COVERAGE]` block; never changes the exit code.

- [ ] **Step 1: Write the failing tests:** `test_six_paths_pass_and_seven_warn`, `test_a_leaf_with_four_liquid_members_is_too_small`, `test_a_leaf_with_41_members_is_too_large`, `test_coverage_counts_links_and_paths_per_ticker` (fixture: 3 tickers with 1, 2 and 7 paths → `links == 10`, `paths_per_ticker == {1: 1, 2: 1, 7: 1}`), `test_coverage_without_tag_health_omits_size_fields`.
- [ ] **Step 2: Run** `uv run python -m unittest tests.test_audit_theme_tags -v`. Expected: the new tests FAIL.
- [ ] **Step 3: Implement** the constants, config values and `coverage_summary`; print the block after the other sections.
- [ ] **Step 4: Run** the tests, then `uv run python tools/audit_theme_tags.py`. Expected: tests PASS; the audit prints `[COVERAGE]` and exits 0 (the current tags carry no `[BUG]`).
- [ ] **Step 5: Commit** `git commit -m "Audit tags against a 6-path cap and 5-40 stock sub-themes"`.

### Task 4: Rewrite the tagging rules

**Files:**
- Modify: `.claude/skills/audit-theme-tags/SKILL.md` (rule 3, rule 5, the `[SIZE]` row, Phase 4b thresholds, Phase 5 including the padding ban near line 162), `.claude/routines/theme_tag_audit.md` (only where it restates a rule), `CLAUDE.md` (Theme Taxonomy and Tag health sections), `CONCEPTS.md` (the leaf and cross-listing terms, if it defines them)

- [ ] **Step 1: Rewrite the rules** to Decisions 1–6:
  - Rule 3: "1–6 paths per ticker. The first is the main narrative. The audit reports more than 6."
  - Rule 5: the membership rule and its three reason kinds; every new link goes through `--reasons`.
  - Replace the padding ban with the evidence bar: a link without one of the three reasons is not made; a co-movement score alone never earns a link.
  - Sub-theme rule: a narrative traders buy and sell together, 5–40 stocks trading $5M a day; split above 40, merge or drop under 5.
  - Candidate sources: IBKR (`search_investment_topics` → `get_theme_details`; `get_company_themes` for one stock), `tag_health.json` candidates, web search.
  - Phase 5 caps: keep per-run caps for the routine, and say that the one-time rebuild (Task 5) is exempt.
- [ ] **Step 2: Verify** with `grep -n "max 3\|1–3 paths\|1-3 paths\|distinct material revenue" .claude/skills/audit-theme-tags/SKILL.md CLAUDE.md .claude/routines/theme_tag_audit.md`. Expected: no line that still states the old rule.
- [ ] **Step 3: Run** `uv run python -m unittest discover -s tests`. Expected: PASS (some markup tests read CLAUDE.md-adjacent docs).
- [ ] **Step 4: Commit** `git commit -m "Rewrite the theme tagging rules for wider cross-listing"`.

### Task 5: Rebuild the taxonomy and tags, one L1 per commit

**Order:** Quantum Computing, Cybersecurity, then the remaining L1s from most tagged stocks to fewest (Fintech & Crypto, AI, Biotech, Software & Internet, Healthcare, Consumer, Industrials, Oil & Gas, Metals & Mining, MedTech, Defense & Aerospace, Semiconductors, and on through every L1 in `config/theme_taxonomy.yaml`). `Singleton` and `Geographic` are last; `Geographic` keeps its country leaves.

**Per-L1 procedure (repeat for each L1):**

- [ ] **Step 1: Draft the sub-theme tree** for the L1 in `config/theme_taxonomy.yaml`: narratives, 5–40 liquid stocks each (Decision 5). Map every old leaf to its new leaf or leaves.
- [ ] **Step 2: Collect candidates** for each new sub-theme: current members, IBKR topic and company-theme members, `tag_health.json` candidates for the old leaves, and a web search. Keep only stocks with a Decision 1 reason; write the reason.
- [ ] **Step 3: Write the batch file** `<session scratchpad>/<l1>-batch.json` (outside the repo): one entry per changed ticker with its complete path list (main narrative first), `reasons` for every new link, and `reason: "Retag <L1>: <short why>"`. Every holder of a renamed or split leaf is in the file.
- [ ] **Step 4: Apply** `uv run python -m src.themes.retag --batch <file>`. Expected: `Saved N tickers`.
- [ ] **Step 5: Verify** `uv run python tools/audit_theme_tags.py`. Expected: exit 0 (no `[BUG]`); the `[COVERAGE]` block shows the L1's new links. Then `uv run python -m unittest discover -s tests`. Expected: PASS.
- [ ] **Step 6: Commit** the three tag files only: `git commit -m "Retag <L1>: <k> sub-themes, <m> links"`, with a body that lists the new sub-themes and their stock counts.

After Quantum Computing and Cybersecurity, run Task 7's comparison once as a check on the method, and record the result in the ledger before going on.

### Task 6: Run tag health on the new tags

**Files:** none committed except as stated.

- [ ] **Step 1:** Build `data/tag_health.json` from local prices: `uv run python -c "from src.themes.tag_health import export_tag_health; export_tag_health()"` (it reads `data/price_daily_ta.pkl`; if that file is missing, run steps 1–2 of the daily workflow locally first). Expected: a file dated today. Do not commit it; the daily run rewrites it.
- [ ] **Step 2:** Run `uv run python tools/audit_theme_tags.py`. Expected: exit 0; `[SIZE]` and `[COHESION]` lists to read.
- [ ] **Step 3:** Fix each `[SIZE]` leaf (split above 40, merge or cross-list under 5) and each `[COHESION]` misfit that has no Decision 1 reason, through more batch files, one commit per L1 touched.

### Task 7: Compare with the external map, and re-run the floor study

**Files:**
- Create: `tools/compare_theme_map.py`
- Test: `tests/test_compare_theme_map.py`
- Modify: `CLAUDE.md` (Themes Tab section)

**Interfaces:**
- Produces: `REFERENCE` dict in `tools/compare_theme_map.py` with the external map's measured figures for 2026-11-30: `subthemes_min: 300`, `size_p10_p50_p90: (4.5, 16.5, 46)`, `vol_p10_p50_p90: (0.17, 0.43, 0.96)`, `r5_p10_p50_p90: (0.033, 0.100, 0.167)`, and its top 11 rows (Post-Quantum Cryptography 12 stocks +33.8%, Quantum Components & Materials 12 +32.0%, Quantum Processing Hardware 11 +26.2%, Photonic Materials & Substrates 4 +25.8%, Quantum Software & Algorithms 13 +25.1%, Alzheimer's Disease Therapeutics 22 +24.9%, OT & Industrial Cybersecurity 20 +24.8%, Quantum-as-a-Service 9 +23.7%, Electronic-Grade Industrial Gases 3 +21.9%, Hardware Security 17 +21.8%, Edge Security & Zero Trust 13 +20.0%).
- Produces: `map_stats(snapshot: dict) -> dict` with the same keys from one `build_theme_map` snapshot's `leaves`, and CLI `--session 2026-11-30 --floors 0 1e6 2e6 5e6 10e6`, which downloads Yahoo prices for every tagged ticker, builds the map, prints ours beside `REFERENCE`, and prints the floor study table (sub-themes, stocks kept, dollar volume kept, rank correlation, top-20 overlap).

- [ ] **Step 1: Write the failing test** `test_map_stats_reads_sizes_and_moves` (a 3-leaf fixture snapshot → exact p50 size and r5).
- [ ] **Step 2: Run** `uv run python -m unittest tests.test_compare_theme_map -v`. Expected: FAIL.
- [ ] **Step 3: Implement** `map_stats` and the CLI.
- [ ] **Step 4: Run** the test, then `uv run python tools/compare_theme_map.py --session 2026-11-30 --floors 0 1e6 2e6 5e6 10e6`. Expected: both tables print.
- [ ] **Step 5: Run** the downstream and radar checks: market_history's tag tests per CLAUDE.md (`tests.test_tags` against this checkout), and `uv run python tools/validate_radar.py --episodes tools/radar_episodes.yaml`. Record pass or fail; do not retune.
- [ ] **Step 6: Record** the comparison in CLAUDE.md's Themes Tab section (dated figures, ours beside the reference), and commit `git commit -m "Compare the retagged theme map with the external map"`.
- [ ] **Step 7: Report** to the user: the comparison table, the floor study, sub-themes still under 5 or over 40, tickers over 6 paths, and the radar and market_history results. The user decides whether 6 paths and the $5M floor stay.
