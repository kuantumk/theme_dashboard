# Theme Explorer Tab Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add a "Themes" tab, with time travel, that plots every theme by 21-session volatility against 5-session return, as Marios's theme map does. Rename the current Themes tab to "Themes Tickers" and have it load collapsed. Remove the 20EMA tabs. Make the tab bar draggable instead of scrollable.

**Architecture:**
- A new pure builder, `src/themes/theme_map.py`, turns `price_daily_ta.pkl`, the tags and `fundamentals.db` into `docs/data/theme_map.json` (newest session) and `docs/data/theme_map_history.json` (every session in the last 180 calendar days). The export calls it in one new step. The history is rebuilt from the price pickle on every run, like the radar's, so it backfills on the first run.
- The browser draws the scatter as an SVG in the chart pane and the theme list in the list pane. A ticker click swaps the scatter for the TradingView chart.
- The other three parts are edits to `docs/index.html`, `docs/app.js` and `docs/style.css`, plus one deletion across Python, config, tests and docs.

**Tech Stack:** Python 3.11, pandas/numpy, unittest; vanilla JS, SVG, CSS. The dashboard has no JS test runner: its tests are Python files that read `index.html`, `app.js` and `style.css` as text. Browser behaviour is checked in the preview pane (`.claude/launch.json` → `dashboard`, port 8777).

**Spec:** The user's request of 2026-12-11, restated and confirmed in the session. Axes confirmed earlier: across = 21-session volatility, up = 5-session return.

## Decisions

The user confirmed the restatement, then set Decisions 1 and 9 on 2026-12-11. The others are defaults the user has seen and not changed.

1. **Universe (user, 2026-12-11).** Every tagged ticker with a bar on the session and a 20-session average dollar volume of at least **$5M** on that session. No price floor, so the post-quantum names count once they trade $5M a day; the higher dollar floor removes the noise a price floor would otherwise catch. Index tickers never count (`INDEX_TICKERS`).
2. **A theme needs at least 3 such stocks** to be plotted or listed.
3. **Theme 5-session return = the median of its members' 5-session returns.** Marios's method is unknown. The other theme tool in the replies uses the mean (its Post-Quantum +142.5% is exactly the mean of its five names). A mean breaks on a reverse split that Yahoo did not adjust: on 2026-12-03, FCHL went from $0.007 to $1.48 in one bar (+13,355%) and CHSN from $0.039 to $5.49. Those two bars put the `Education / Higher Education` mean at +1,485% (median +1.1%) and `Consumer / Food & Beverage` at +229% (median −0.4%). Both stocks would fail the $5M floor, but a liquid name can carry an unadjusted split too.
4. **Theme volatility = the annualized standard deviation of the basket's daily median return over the last 21 sessions**, today included, as Marios's chart does.
5. **Sort options:**
   - Top performers: 5-session return, highest first.
   - Short interest: the mean short % of float over members with data, highest first. The row shows how many members have data, because `fundamentals.db` covers screened tickers only.
   - VARS: the mean member VARS, highest first.
   - Tightness: the mean member `tightness` ratio, lowest (tightest) first. NaN is skipped, never read as 0 (CLAUDE.md: a zero-filled `tightness` reads as perfectly tight).
6. **"Themes" = our L1s; "Sub-themes" = our leaves.** An L1's members are the union of its leaves' members. `Singleton` and `Uncategorized` are not themes. Code and JSON say `l1s` and `leaves`, per the CLAUDE.md vocabulary rule; only the UI says "Themes" and "Sub-themes".
7. **Benchmark: SPX (`^GSPC`)**, as on Marios's chart.
8. **The chart pane always holds the scatter.** Member tickers are plain labels. (Changed on 2026-12-12 at the user's request: the first version swapped a TradingView chart in for the scatter on a ticker click. Each dot's area follows its stock count on a fixed scale, measured on the external map.)
9. **Time travel, backfilled (user, 2026-12-11).** `theme_map_history.json` holds one snapshot per session for the last 180 calendar days (`THEMES_HISTORY_DAYS`), rebuilt from `price_daily_ta.pkl` on every run. The pickle holds about 500 sessions, so the first run fills the whole window. What a back-dated session can and cannot show:
   - **5-session return, volatility, VARS, tightness and liquidity are point in time.** Each comes from the bars up to that session.
   - **Short interest is the newest session only.** Finviz publishes one current figure; pinning it on an old session would be a fabricated reading (the CLAUDE.md SI and highlight rules). Back-dated rows show "—", and the short-interest sort puts them last.
   - **Membership uses today's tags**, as every rebuilt history in this repo does. A back-dated session shows today's leaves, for example Post-Quantum Cryptography on 2026-11-30, although that leaf was created on 2026-12-11.
   - **Size budget: 20 MB** of compact JSON. Task 4 measures it. Over budget, the stocks map moves to arrays.
10. **20EMA removal deletes `docs/data/ema20.json` and `ema20_history.json`** in the same PR, because no run will rewrite them. The `ema20` indicator column stays: other tabs, the `htf` screener and market_history read it. Checked 2026-12-11: market_history and winner_research `origin/main` reference none of the removed names.

## Global Constraints

- Prose (comments, docs, PR text) follows the user's ASD-STE100 rules. Comments explain why, never the editing process.
- Code-fix commits do not include regenerated `docs/data/*.json`. The two deletions in Decision 10 are the only exception. Run `git checkout -- docs/data/` after any local export.
- A new colour class needs a card in `docs/legends.js` (`tests/test_dashboard_legends.py` fails otherwise).
- Never give a dimming or highlight class a layout-affecting property on radar chips (`syncRadarClamps` measures chip wrapping).
- Run `uv run python -m unittest discover -s tests` before each commit. The baseline on `f6836cc` is green.

## Review Focus

1. **A theme whose members are all illiquid or stale.** It must not appear, and its L1 must not count those stocks. Tested in Task 4.
2. **A member in two leaves of one L1** is counted once in that L1. Tested in Task 4.
3. **Search with no match** shows a "No theme matches" line, not an empty pane, and dims every dot. Checked in Task 5's browser step.
4. **A missing `theme_map.json`** (the first deploy, before the daily run writes it) shows a "Theme map data arrives with the next daily run" line, not a broken tab. Tested in Task 5.
6. **A back-dated session with short interest sorting.** Every row's short value is null; the list must still render, in a stable order, with "—" in the short column. Tested in Task 4 (nulls) and checked in Task 5's browser step.
5. **A drag on the tab bar that ends over a tab** must not open that tab. A plain click must still open it. Checked in Task 2's browser step.

---

### Task 1: Remove the 20EMA tabs and their setup finder

**Files:**
- Delete: `src/screening/ema20_setups.py`, `tests/test_ema20_setups.py`, `docs/data/ema20.json`, `docs/data/ema20_history.json`
- Modify: `run_daily_workflow.py:135` (union adds `['ema20']`), `:216-218` (step 5b)
- Modify: `src/reporting/export_dashboard_data.py:1953-2040` (`_build_ema20_snapshot`, `export_ema20`, its sort table) and `:2997` (`step('ema20', …)`)
- Modify: `config/workflow_config.yaml:107-` (the `ema20_tab:` block and its comment)
- Modify: `docs/index.html:55-56` (two tab buttons), the `content-ema20` and `content-ema20viz` blocks
- Modify: `docs/app.js`: `EMA20_DATA_URL`/`EMA20_HISTORY_URL` (24-25), the `ema20` TABS entry (1615-1617), the `ema20short`/`ema20long` ZONE_MODES entries (1876-1877), `renderEma20`/`EMA20_SIDES` (3038-), the 20EMA column specs (`lead`, `gap`, `days` near 2799) if nothing else uses them
- Modify: `docs/style.css:410` (`#ema20-left`)
- Modify: `tests/test_dashboard_panel_layout.py` (`"#ema20-left": 530`), `tests/test_dashboard_zone_map_markup.py:200-220` (the 20EMA test)
- Modify: `CLAUDE.md` (the "20EMA tab" section at line 235 and its mentions at 243 and 579; step 5b in Data Flow), `CONCEPTS.md`

**Interfaces:**
- Keeps: `_ranked_sections` (Python) and `renderSidedSections` (JS). The Trending tab uses both.
- Produces: no TABS entry, zone mode or tab id named `ema20` or `ema20viz`.

- [ ] **Step 1: Change the tests first.** Delete `tests/test_ema20_setups.py` and the 20EMA case in `test_dashboard_zone_map_markup.py`. Add this to `tests/test_dashboard_zone_map_markup.py`:

```python
def test_the_20ema_tabs_are_gone(self):
    self.assertNotIn('data-tab="ema20"', HTML)
    self.assertNotIn('data-tab="ema20viz"', HTML)
    self.assertNotIn("ema20short", APP)
    self.assertNotIn("EMA20_DATA_URL", APP)
```

Remove `"#ema20-left": 530` from `PER_TAB_WIDTHS`.

- [ ] **Step 2: Run it and see it fail**

Run: `uv run python -m unittest tests.test_dashboard_zone_map_markup -v`
Expected: FAIL on `test_the_20ema_tabs_are_gone`.

- [ ] **Step 3: Delete the feature** in every file listed above. Before deleting a JS column spec or CSS rule, grep that nothing else uses it.

- [ ] **Step 4: Check that nothing still names it**

Run: `git grep -n -I "ema20_setups\|export_ema20\|_build_ema20\|ema20_tab\|EMA20_SIDES\|renderEma20\|ema20viz\|zone_map_short\|ema20\.json\|ema20_history" -- . ":!docs/plans" ":!docs/superpowers"`
Expected: no output.

- [ ] **Step 5: Run the suite** (`uv run python -m unittest discover -s tests`). Expected: OK.

- [ ] **Step 6: Commit**

```bash
git add -A src/screening/ema20_setups.py tests/test_ema20_setups.py docs/data/ema20.json docs/data/ema20_history.json \
  run_daily_workflow.py src/reporting/export_dashboard_data.py config/workflow_config.yaml docs/index.html docs/app.js \
  docs/style.css tests/test_dashboard_panel_layout.py tests/test_dashboard_zone_map_markup.py CLAUDE.md CONCEPTS.md
git commit -m "Remove the 20EMA tabs and their setup finder"
```

---

### Task 2: A draggable tab bar with no scrollbar

**Files:**
- Modify: `docs/style.css:273-283` (`.tab-bar`)
- Modify: `docs/app.js` (new `initTabBarDrag()`, called beside `initTabs()`)
- Create: `tests/test_dashboard_tab_bar.py`

**Interfaces:**
- Produces: `initTabBarDrag()`. A mouse drag of more than `TAB_DRAG_THRESHOLD_PX` (5) scrolls `.tab-bar` sideways and swallows the click that ends the drag. Touch keeps the browser's own swipe scroll.

- [ ] **Step 1: Write the failing test**

```python
class TabBarTests(unittest.TestCase):
    def test_the_tab_bar_hides_its_scrollbar_but_still_scrolls(self):
        rule = css_rule(".tab-bar")          # helper: the declarations of one selector, comments stripped
        self.assertIn("overflow-x: auto", rule)
        self.assertIn("scrollbar-width: none", rule)
        self.assertIn("display: none", css_rule(".tab-bar::-webkit-scrollbar"))

    def test_a_mouse_drag_scrolls_the_bar_and_swallows_the_click(self):
        self.assertIn("function initTabBarDrag", APP)
        self.assertRegex(APP, r"TAB_DRAG_THRESHOLD_PX\s*=\s*5")
        self.assertRegex(APP, r"pointerType\s*!==\s*'mouse'")
        self.assertRegex(APP, r"addEventListener\('click',[^)]*\{\s*capture:\s*true")
        self.assertIn("initTabBarDrag()", APP)
```

- [ ] **Step 2: Run it and see it fail**

Run: `uv run python -m unittest tests.test_dashboard_tab_bar -v`
Expected: FAIL (no rule, no function).

- [ ] **Step 3: Implement**
  - CSS: add `scrollbar-width: none` to `.tab-bar`; add `.tab-bar::-webkit-scrollbar { display: none; }`; add `cursor: grab` while the bar overflows (`.tab-bar.can-drag`) and `cursor: grabbing` during a drag (`.tab-bar.dragging`).
  - JS: `pointerdown` records `startX` and `scrollLeft` for mouse pointers only. `pointermove` past the threshold sets `dragging`, sets `scrollLeft = start − dx`, and captures the pointer. On `pointerup` after a drag, a capture-phase `click` listener on the bar stops that one click. A `ResizeObserver` toggles `can-drag` when `scrollWidth > clientWidth`.
  - A comment says why touch is left alone: the native swipe already scrolls the bar.

- [ ] **Step 4: Run the test** (`uv run python -m unittest tests.test_dashboard_tab_bar -v`). Expected: PASS.

- [ ] **Step 5: Check it in the browser.** Start the `dashboard` preview and set the viewport to 900 px wide.
  - Confirm no scrollbar shows under the tabs.
  - Drag the bar left. Confirm the hidden tabs come into view and the tab under the pointer does not open.
  - Click a tab. Confirm it opens.
  - Take a screenshot as proof.
  - Reset the viewport with the `desktop` preset.

- [ ] **Step 6: Suite, then commit** `git commit -m "Drag the tab bar sideways instead of scrolling it"`

---

### Task 3: Rename Themes to "Themes Tickers" and load it collapsed

**Files:**
- Modify: `docs/index.html:49` (label), the `#time-travel-bar` block (new button after `#time-travel-dates`)
- Modify: `docs/app.js`: `renderThemes` (2522-), `syncRadarClamps` (2673), `nextVisibleIndex` (400), a new `toggleRadarLeaf` and `setAllRadarLeaves`
- Modify: `docs/style.css`: a collapsed-leaf rule; `#themes-left` gets its own measured width
- Modify: `tests/test_dashboard_panel_layout.py` (`PER_TAB_WIDTHS` gains `#themes-left`)
- Create: `tests/test_dashboard_themes_tickers.py`
- Modify: `CLAUDE.md` (the L1 Radar section's "Themes tab" wording, and the panel-width list)

**Interfaces:**
- Produces:
  - Module state `radarOpenLeaves` (a `Set` of leaf names), which survives a time-travel re-render.
  - A leaf block renders as `<div class="radar-leaf">`, plus `open` when its name is in the set.
  - The button `#themes-expand-btn`, with the labels "Expand all" and "Collapse all".
- Arrow keys skip a ticker whose leaf is collapsed: `nextVisibleIndex` also skips a link whose `offsetParent` is `null`.

- [ ] **Step 1: Write the failing tests**

```python
def test_the_tab_is_labelled_themes_tickers(self):
    self.assertRegex(HTML, r'data-tab="themes"[^>]*>Themes Tickers<')

def test_leaves_render_collapsed_unless_opened(self):
    self.assertIn("radarOpenLeaves", APP)
    self.assertRegex(APP, r"radar-leaf\$\{radarOpenLeaves\.has\(")
    self.assertIn("display: none", css_rule(".radar-leaf:not(.open) .radar-stocks-wrap"))

def test_the_expand_button_sits_after_the_dates_and_toggles_every_leaf(self):
    bar = HTML.split('id="time-travel-bar"')[1].split("</div>\n        <div id=\"themes-container\"")[0]
    self.assertLess(bar.index('id="time-travel-dates"'), bar.index('id="themes-expand-btn"'))
    self.assertLess(bar.index('id="themes-expand-btn"'), bar.index('class="tt-filters"'))
    self.assertIn("function setAllRadarLeaves", APP)

def test_arrow_keys_skip_tickers_in_collapsed_leaves(self):
    body = APP.split("function nextVisibleIndex")[1].split("\n  }\n")[0]
    self.assertIn("offsetParent", body)
```

- [ ] **Step 2: Run them and see them fail**

Run: `uv run python -m unittest tests.test_dashboard_themes_tickers -v`
Expected: FAIL on all four.

- [ ] **Step 3: Implement.**
  - Clicking `.radar-leaf-hdr` toggles that leaf and runs `syncRadarClamps`; an opened leaf is measurable only after it shows.
  - The button flips every leaf, then relabels itself.
  - A caret (▸/▾) on each leaf header shows its state.
  - A TIGHT-strip pin still scrolls to its L1 block.

- [ ] **Step 4: Measure `#themes-left` in the browser.** At 1440 px, find the width the time-travel bar needs on one row with the new button. Measure by vertical centre, as CLAUDE.md says. Add 28 px padding and a 6 px scrollbar, round up, and pin the value in CSS and in `PER_TAB_WIDTHS`.

- [ ] **Step 5: Run the tests** (`uv run python -m unittest tests.test_dashboard_themes_tickers tests.test_dashboard_panel_layout -v`). Expected: PASS.

- [ ] **Step 6: Browser check.**
  - The tab loads with every leaf collapsed.
  - Clicking one leaf shows its chips with the existing `+N more` clamp.
  - "Expand all" opens every leaf; "Collapse all" folds them.
  - Arrow keys skip collapsed tickers.
  - Take a screenshot.

- [ ] **Step 7: Suite, then commit** `git commit -m "Rename Themes to Themes Tickers and load its leaves collapsed"`

---

### Task 4: The theme-map builder and export

**Files:**
- Create: `src/themes/theme_map.py`, `tests/test_theme_map.py`
- Modify: `config/workflow_config.yaml` (new `theme_map:` block), `src/reporting/export_dashboard_data.py` (`export_theme_map`, one `step` in `export_all`, writing both files)

**Interfaces:**
- Consumes: `daily_returns` from `src/themes/tag_health.py` (excludes `INDEX_TICKERS`); `_load_fundamentals_for_tickers` from the exporter; `load_ticker_themes`.
- Produces:
  - `@dataclass(frozen=True) class ThemeMapParams(min_dollar_vol: float, min_members: int, move_window: int, vol_window: int, benchmark: str)` with `from_config(cfg)`.
  - `build_theme_map(price_data: Mapping[str, DataFrame], themes: Mapping[str, list[str]], fundamentals: Mapping[str, dict], params: ThemeMapParams, session: pd.Timestamp | None = None) -> dict`. `session` defaults to SPY's last bar. Every figure reads only bars up to `session`. `fundamentals` is applied only when `session` is the newest bar; otherwise `short` is null for every stock and theme.
  - `build_theme_map_history(price_data, themes, fundamentals, params, days: int = 180) -> list[dict]`, newest first: one `build_theme_map` per SPY session within `days` calendar days of the newest. Compute the returns matrix once and slice it per session; do not reload or re-slice every frame per session.
  - `export_theme_map(out_dir: Path = OUTPUT_DIR) -> Path` in the exporter. It writes `theme_map.json` (the newest snapshot, indent 1) and `theme_map_history.json` (the list, compact separators).
  - The payload shape, which Task 5 reads:

```json
{"report_date": "2026-12-11",
 "params": {"min_dollar_vol": 2000000, "min_members": 3, "move_window": 5, "vol_window": 21, "benchmark": "^GSPC"},
 "benchmark": {"ticker": "^GSPC", "label": "SPX", "r5": 0.0629, "vol21": 0.318},
 "l1s":    [{"name": "Quantum Computing", "n": 13, "r5": 0.70, "vol21": 1.08,
             "short": 12.3, "n_short": 6, "vars": 1.2, "tightness": 0.41, "n_tight": 3,
             "members": ["ARQQ", "BTQ"]}],
 "leaves": [{"name": "Quantum Computing / Post-Quantum Cryptography", "l1": "Quantum Computing", "...": "same fields"}],
 "stocks": {"LAES": {"r5": 2.0, "vol21": 1.37, "vars": -1.65, "short": 18.2,
                     "tightness": 0.33, "tight": true, "close": 3.53, "dollar_vol": 69300000}}}
```

Fixed definitions:
- A member's `r5` is the product of its last `move_window` daily returns (plus one each), minus 1.
- Its `vol21` is the standard deviation of its last `vol_window` daily returns × √252.
- A theme's `r5` is the median member `r5`. Its `vol21` comes from the row-wise median daily return of its members, over the same window.
- `short` is from `fundamentals[t]["short_interest"]`. `vars`, `tightness` and `tight` (`tight_range`) are from the ticker's last bar in `price_daily_ta.pkl`.
- Averages skip `None` and NaN. `n_tight` counts `tight_range` that is True; `bool(NaN)` must not count.
- The `stocks` map holds every member of every listed theme, and no one else.
- Eligibility is decided per session: a stock with no bar on the session, or under $5M of 20-session dollar volume as of that session, is out of that session only.
- Floats are rounded to 4 places; `dollar_vol` to 0.

- [ ] **Step 1: Write the failing tests**

Build synthetic frames as `tests/test_tag_health.py` does: seeded returns, about 60 sessions, `SPY` and `^GSPC`, and columns `close`, `volume`, `vars`, `tightness`, `tight_range`.

```python
def test_a_leaf_return_is_the_median_member_move(self):      # one member x17 on its last bar
    self.assertAlmostEqual(leaf["r5"], np.median([r5(t) for t in ("A", "B", "C", "D")]), places=4)

def test_leaf_volatility_is_the_basket_median_return_annualised(self):
    expected = med_returns.iloc[-21:].std() * np.sqrt(252)
    self.assertAlmostEqual(leaf["vol21"], round(expected, 4), places=4)

def test_an_l1_counts_a_ticker_in_two_of_its_leaves_once(self):
    self.assertEqual(l1["n"], 5); self.assertEqual(l1["members"].count("A"), 1)

def test_illiquid_and_stale_stocks_do_not_count(self):
    self.assertNotIn("THIN", out["stocks"]); self.assertNotIn("OLD", out["stocks"])

def test_a_theme_under_min_members_is_left_out(self):
    self.assertNotIn("Space / Infrastructure", [x["name"] for x in out["leaves"]])

def test_averages_skip_missing_values_and_never_read_nan_as_tight(self):
    # B has no fundamentals row and NaN tightness and tight_range
    self.assertEqual(leaf["n_short"], 3); self.assertEqual(leaf["n_tight"], expected_true_count)
    self.assertAlmostEqual(leaf["tightness"], np.mean([tight(t) for t in ("A", "C", "D")]), places=4)

def test_index_tickers_are_never_stocks_and_the_benchmark_is_spx(self):
    self.assertNotIn("^GSPC", out["stocks"]); self.assertNotIn("SPY", out["stocks"])
    self.assertEqual(out["benchmark"]["ticker"], "^GSPC"); self.assertIsNotNone(out["benchmark"]["vol21"])

def test_singleton_is_not_a_theme(self):
    self.assertNotIn("Singleton", [x["name"] for x in out["l1s"]])

def test_a_back_dated_session_reads_only_its_own_bars(self):
    # cut every frame at session s and build; must equal building the full frames at session=s
    self.assertEqual(build_theme_map(cut_at(px, s), THEMES, {}, P), build_theme_map(px, THEMES, {}, P, session=s))

def test_short_interest_reaches_the_newest_session_only(self):
    hist = build_theme_map_history(px, THEMES, FUND, P, days=30)
    self.assertIsNotNone(hist[0]["leaves"][0]["short"])
    self.assertTrue(all(x["short"] is None for snap in hist[1:] for x in snap["leaves"]))

def test_history_is_newest_first_and_inside_the_window(self):
    dates = [h["report_date"] for h in hist]
    self.assertEqual(dates, sorted(dates, reverse=True))
    self.assertLessEqual((pd.Timestamp(dates[0]) - pd.Timestamp(dates[-1])).days, 30)
```

- [ ] **Step 2: Run them and see them fail**

Run: `uv run python -m unittest tests.test_theme_map -v`
Expected: `ModuleNotFoundError: src.themes.theme_map`.

- [ ] **Step 3: Implement `build_theme_map`.** One returns matrix for all eligible stocks; leaves and L1s read from it. The module docstring says what the file is for and why the median is used (Decision 3). Then add the config block:

```yaml
theme_map:
  # docs/data/theme_map.json for the Themes tab (src/themes/theme_map.py).
  min_dollar_vol: 5000000   # 20-session average dollar volume; no price floor
  min_members: 3
  move_window: 5            # up axis: 5-session return
  vol_window: 21            # across axis: 21-session volatility, annualised
  benchmark: "^GSPC"
```

Add `export_theme_map` and `step('theme map', export_theme_map)` after the `trending` step in `export_all`.

- [ ] **Step 4: Run the tests** (`uv run python -m unittest tests.test_theme_map -v`). Expected: PASS (11 tests).

- [ ] **Step 5: Build one real file locally.**
  - Use cached Yahoo prices for the tagged tickers, plus the two indices, with the indicator pipeline run over them. Or use `price_daily_ta.pkl` if present.
  - Check that `Quantum Computing / Post-Quantum Cryptography` appears with `n` ≥ 4.
  - Check that SPX's `vol21` is between 0.05 and 1.0.
  - Build the history and record its size and build time. Over 20 MB, move the stocks map to arrays (Decision 9) before going on.
  - Write the file to the scratchpad, never to `docs/data/`.
  - If no indicator pickle can be built in reasonable time, record that the real-data check waits for the first daily run.

- [ ] **Step 6: Suite, then commit** `git commit -m "Build the theme map: 5-session return against 21-session volatility"`

---

### Task 5: The new Themes tab

**Files:**
- Modify: `docs/index.html`: a tab button `data-tab="thememap"` labelled "Themes" before the Themes Tickers button; a `content-thememap` block
- Modify: `docs/app.js`: `THEME_MAP_URL`, `THEME_MAP_HISTORY_URL`, a `thememap` entry in `TABS` (so the shared session bar, history loading and `Loading <date>…` state apply), `renderThemeMap`, `renderThemeMapList`, `renderThemeMapChart`, `redrawThemeMapNow`, map/chart swap after `openChart('thememap', …)`, tab-switch and resize hooks
- Modify: `docs/style.css`: the `thememap` layout, list rows, the expanded member table, `.tm-*` SVG classes
- Modify: `docs/legends.js`: one card for the theme-map dots and benchmark
- Create: `tests/test_dashboard_theme_map.py`
- Modify: `CLAUDE.md`: a new "Themes tab (theme map)" section; add the tab to Dashboard Time Travel and its rebuilt-history list

**Interfaces:**
- Consumes: `theme_map.json` (Task 4 shape); the existing document click handler, which calls `openChart(tabId, sym)` for any `.tn-link`.
- Produces this markup:
  - `#thememap-left` (list pane) holds:
    - a time-travel bar with `#thememap-tt-dates`, as every time-travelled tab has;
    - `#thememap-level` with two buttons, `data-level="l1s"` ("Themes") and `data-level="leaves"` ("Sub-themes");
    - `#thememap-search`, a text input with the placeholder "Search themes";
    - `#thememap-sort`, a select with options `r5` "Top performers", `short` "Short interest", `vars` "VARS" and `tightness` "Tightness";
    - `#thememap-list`.
  - `#thememap-right` (chart pane) holds `#thememap-map` (the SVG `#thememap-svg`) and `#thememap-chart-area` (the TradingView target), plus `#thememap-back` ("Map").
  - The class `show-chart` on `#thememap-right` shows the chart and hides the map.
- A row (`.tm-row`) shows the name (and its L1 for a leaf), the stock count, the 5-session return, and the active sort value (with `n_short/n` for short interest). A click toggles `.tm-row.open` and renders its member table:

| Ticker (`.tn-link`) | 5D | Vol | VARS | Short% | Tight |
|---|---|---|---|---|---|

  The table is sorted by 5D, highest first.
- The scatter:
  - Across: `vol21` in %, from 0 to the maximum. Up: `r5` in %, with a 0 line.
  - Dashed lines through the benchmark, which is drawn as a diamond labelled "SPX".
  - Dot radius grows with √n.
  - Classes: `.tm-dot.up` for `r5 ≥ 0`, `.tm-dot.dn` below 0, `.tm-dot.sel` for the selected row, `.tm-dot.dim` for a search miss.
  - Labels on the 10 highest `r5` dots and on the selected dot.
  - A dot click selects, opens and scrolls to its row. A tooltip (`<title>`) shows the name, n, 5D and Vol.

- [ ] **Step 1: Write the failing tests** in `tests/test_dashboard_theme_map.py`:

```python
def test_the_themes_tab_sits_before_themes_tickers(self):
    order = re.findall(r'data-tab="([^"]+)"', TAB_BAR)
    self.assertEqual(order.index("thememap") + 1, order.index("themes"))
    self.assertRegex(HTML, r'data-tab="thememap"[^>]*>Themes<')

def test_the_list_pane_has_level_search_and_sort(self):
    for id_ in ("thememap-level", "thememap-search", "thememap-sort", "thememap-list"):
        self.assertIn(f'id="{id_}"', BLOCK)
    for value, label in (("r5", "Top performers"), ("short", "Short interest"),
                         ("vars", "VARS"), ("tightness", "Tightness")):
        self.assertRegex(BLOCK, rf'<option value="{value}"[^>]*>{label}<')

def test_tightness_sorts_tightest_first_and_the_rest_highest_first(self):
    self.assertRegex(APP, r"tightness:\s*\{[^}]*ascending:\s*true")

def test_a_missing_file_says_when_data_arrives(self):
    self.assertIn("Theme map data arrives with the next daily run", APP)

def test_the_chart_pane_keeps_the_map_beside_the_chart_target(self):
    right = BLOCK.split('id="thememap-right"')[1]
    self.assertIn('id="thememap-map"', right); self.assertIn('id="thememap-chart-area"', right)
    self.assertIn('id="thememap-back"', right)

def test_the_theme_map_has_a_session_bar_and_a_tabs_entry(self):
    self.assertIn('id="thememap-tt-dates"', BLOCK)
    self.assertRegex(APP, r"id:\s*'thememap'[^}]*historyUrl:\s*THEME_MAP_HISTORY_URL")

def test_a_back_dated_row_prints_a_dash_for_short_interest(self):
    self.assertRegex(APP, r"short\s*==\s*null\s*\?\s*'—'")
```

- [ ] **Step 2: Run them and see them fail**

Run: `uv run python -m unittest tests.test_dashboard_theme_map -v`
Expected: FAIL on all six.

- [ ] **Step 3: Implement** the markup, the loader, the list, the scatter and the swap, following the interfaces above.
  - Draw the SVG from the pane's current size, and redraw on tab switch and window resize, as `redrawZoneMapsNow` does.
  - Escape every name with the existing `escHtml`/`escAttr`.
  - Add the legend card for the `.tm-*` classes.

- [ ] **Step 4: Run the tests** (`uv run python -m unittest tests.test_dashboard_theme_map tests.test_dashboard_legends -v`). Expected: PASS.

- [ ] **Step 5: Browser check with a real file.** Copy the Task 4 scratch files to `docs/data/theme_map.json` and `docs/data/theme_map_history.json` for the check only, start the `dashboard` preview, and confirm:
  - The scatter draws with labelled dots and the SPX diamond.
  - Themes and Sub-themes switch the list and the dots.
  - Each sort reorders the list (tightness tightest first).
  - Search filters rows and dims dots; a miss shows "No theme matches".
  - A row click expands its stocks; a ticker click shows the chart; "Map" returns.
  - A dot click opens its row.
  - The session bar lists back-dated sessions; picking one redraws the map and list for that date, and short interest reads "—" there.
  - The console shows no errors.

  Take a screenshot. Then delete the two copied files (they are untracked).

- [ ] **Step 6: Suite, then commit** `git commit -m "Add the Themes tab: theme map with search, sort and drill-down"`

---

## Out of scope

- Changing the radar, the Theme Viz tab or the tag audit.
- Marios's "Show all" filter and "Climbers" flag: neither was requested.

## Downstream check

- No master-table or indicator column changes.
- `theme_map.json` and `theme_map_history.json` are new files that winner_research does not copy.
- The removed `ema20*.json` files and `_build_ema20_snapshot` are not referenced by market_history or winner_research `origin/main` (checked 2026-12-11). State this in the PR description.
