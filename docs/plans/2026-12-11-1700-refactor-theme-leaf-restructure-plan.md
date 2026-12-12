# Theme Leaf Restructure and Audit Upgrade Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make each taxonomy leaf a narrow basket that moves together, so a theme map can show it, and give the weekday audit the data and rules to keep the leaves that way.

**Architecture:** Three parts.
1. A one-time migration through the retag CLI: Quantum Computing gets children, including Post-Quantum Cryptography, and the two `Generalist` leaves are emptied.
2. A new daily exporter, `src/themes/tag_health.py`, writes the committed `data/tag_health.json`. The file holds liquidity, staleness, member co-movement and cross-listing candidates per leaf. The cloud audit routine has no price data, and this file gives it that data.
3. `tools/audit_theme_tags.py` reads the file for four new checks. The audit skill gains a capped leaf-split phase and data-driven Phase 4/5 rules.

**Tech Stack:** Python 3.11, pandas/numpy, unittest, uv.

**Spec:** No separate spec document. The decisions come from the 2026-12-03 to 2026-12-11 session on Marios's theme map and are restated under Decisions below. The theme explorer itself (5-session return against 21-session volatility) is out of scope; it gets its own plan.

## Decisions

1. **The leaf stays the unit.** Our L1 is the theme; our leaf is the sub-theme. The 3-level schema, `validate_path`, `is_valid_tag` and the retag CLI do not change shape.
2. **Leaf size target: 3 to 30 members.** A leaf with more than 30 members, or fewer than 3 members over $2M of 20-day dollar volume, gets a `[SIZE]` warning. These are judgment values, not measured ones.
3. **No new `Generalist` leaves.** The two existing ones (`Cybersecurity / Generalist`, `Fintech & Crypto / Crypto / Generalist`) stay in `theme_taxonomy.yaml` but hold no tickers. Removing the nodes would break three readers:
   - `src/themes/legacy_aliases.py` maps the legacy labels `Cybersecurity` and `Cryptocurrency` to them.
   - market_history validates those aliases against the current taxonomy for 2026-03-01 to 2026-05-15 sessions (`mh/engine.py` `map_legacy`). An invalid alias drops the ticker and can push coverage under its 0.90 floor.
   - `config/etf_themes.yaml` gives ETHU the crypto `Generalist` path.
4. **Co-movement is measured.** For each member, the 63-session correlation of daily returns with the median daily return of the other members of its leaf (leave-one-out). The misfit and candidate thresholds come from a calibration on our own data (Task 5), not from a guess.
5. **No price or market-cap floor at tagging time.** The post-quantum names were under $3 when they moved. The only liquidity rule in the skill becomes "skip names under about $2M a day".
6. **The 3-path cap stays.**
7. **Tags leave the file only for delisted or renamed tickers**, and only through the retag CLI (new `--remove` flag), verified on the web first.

## Global Constraints

- The retag CLI is the only write path for `data/ticker_themes.json`. Never hand-edit the file.
- Use "leaf" in code, config, comments and docs. Do not introduce "sub-theme" as a code term (CLAUDE.md vocabulary rule: one concept, one name).
- Code-fix commits do not include regenerated `docs/data/*.json`. Run `git checkout -- docs/data/` before committing.
- The new workflow step is non-critical: a failure logs a warning and the run continues.
- Prose follows the user's ASD-STE100 rules: short sentences, active voice, one idea per sentence.
- Run the whole suite before each commit: `uv run python -m unittest discover -s tests`.

## Review Focus

1. **A leaf with fewer than 3 members that have price data.** It must not get a correlation (a 2-name leave-one-out median is one stock). Expect `median_corr: null` and no `corr` entries. Test in Task 4.
2. **A ticker in several leaves.** Each leaf scores it separately, and the leave-one-out median excludes it only from its own leaf. Test in Task 4.
3. **A tagged ticker absent from the price data** (OTC, delisted, renamed). It must appear as `[DEAD]`, never crash the exporter or count as illiquid. Test in Tasks 4 and 6.
4. **A stale or missing `data/tag_health.json`.** The audit must skip the four data checks, say why, and keep its exit code. Test in Task 6.
5. **One bad price bar** (a +1,600% print). The leaf median must absorb it; the member's own correlation may fall, which is acceptable. Test in Task 4.

---

### Task 1: Removal in the retag CLI

**Files:**
- Modify: `src/themes/retag.py`
- Create: `tests/test_retag.py`

**Interfaces:**
- Produces: `main(argv: list[str] | None = None) -> None`. The flags `--paths` and `--remove` are mutually exclusive, and one of them is required. `--remove` deletes the ticker's entry and logs `new_paths: []`.

- [ ] **Step 1: Write the failing tests**

Patch `src.themes.theme_registry.TICKER_THEMES_FILE` and `src.themes.retag.THEME_REVIEW_STATE_FILE` to temp paths with `unittest.mock.patch`.

```python
def test_remove_deletes_the_entry_and_logs_it(self):
    # themes file: {"OLD": ["Space / Launch"], "KEEP": ["Space / Launch"]}
    retag.main(["--ticker", "old", "--reason", "Delisted 2026-11", "--remove"])
    self.assertEqual(load(themes_file), {"KEEP": ["Space / Launch"]})
    entry = load(state_file)["manual_retags"][-1]
    self.assertEqual((entry["ticker"], entry["old_paths"], entry["new_paths"]),
                     ("OLD", ["Space / Launch"], []))

def test_remove_of_an_unknown_ticker_exits_without_writing(self):
    with self.assertRaises(SystemExit):
        retag.main(["--ticker", "NOPE", "--reason", "x", "--remove"])
    self.assertFalse(state_file.exists())

def test_paths_and_remove_together_are_refused(self):
    with self.assertRaises(SystemExit):
        retag.main(["--ticker", "OLD", "--reason", "x", "--remove", "--paths", "Space / Launch"])
```

- [ ] **Step 2: Run them and see them fail**

Run: `uv run python -m unittest tests.test_retag -v`
Expected: FAIL. `main()` takes no `argv`, and `--remove` is not a flag.

- [ ] **Step 3: Implement**

Make `main` take `argv` (pass it to `parse_args`). Use an `add_mutually_exclusive_group(required=True)` for `--paths` and `--remove`. Update the module docstring with one removal example and the rule "remove only a delisted or renamed ticker, after a web check".

- [ ] **Step 4: Run the tests and see them pass**

Run: `uv run python -m unittest tests.test_retag -v`
Expected: PASS (3 tests)

- [ ] **Step 5: Commit**

```bash
git add src/themes/retag.py tests/test_retag.py
git commit -m "Let the retag CLI remove a delisted ticker's tags"
```

---

### Task 2: Give Quantum Computing children

**Files:**
- Modify: `config/theme_taxonomy.yaml:12` (header example) and `:261`
- Modify: `tests/test_theme_taxonomy.py:29`
- Modify: `src/themes/theme_taxonomy.py:148` (docstring example)
- Modify: `CLAUDE.md:434`, `.claude/skills/audit-theme-tags/SKILL.md:26`
- Data: `data/ticker_themes.json`, `data/theme_review_state.json` (through the retag CLI only)

**Interfaces:**
- Produces: three leaves that later tasks and the audit read:
  - `Quantum Computing / Processing Hardware`
  - `Quantum Computing / Software & Cloud`
  - `Quantum Computing / Post-Quantum Cryptography`

  After this task, `Singleton` is the only valid bare L1.

- [ ] **Step 1: Change the test first**

In `test_a_bare_l1_is_a_tag_only_when_the_l1_has_no_children`, replace the Quantum line:

```python
self.assertFalse(is_valid_tag("Quantum Computing"))
self.assertTrue(is_valid_tag("Singleton"))
self.assertTrue(is_valid_tag("Quantum Computing / Post-Quantum Cryptography"))
```

- [ ] **Step 2: Run it and see it fail**

Run: `uv run python -m unittest tests.test_theme_taxonomy -v`
Expected: FAIL on the first new assertion.

- [ ] **Step 3: Edit the taxonomy**

Replace `Quantum Computing: {}` with:

```yaml
  Quantum Computing:
    children: ["Processing Hardware", "Software & Cloud",
               "Post-Quantum Cryptography"]
```

Change the header example on line 12 to `"Singleton"`. Post-quantum sits under Quantum Computing, not Cybersecurity, because its pure plays (LAES, ARQQ, BTQ, QNC) traded with the quantum names in November 2026 and not with PANW or ZS.

- [ ] **Step 4: Run the audit and see the bare-L1 bugs**

Run: `uv run python tools/audit_theme_tags.py`
Expected: exit 1 with `[BUG] Bare-L1 paths` listing the 14 Quantum Computing tickers.

- [ ] **Step 5: Retag the 14 tickers**

Keep every other path a ticker has. Use `--reason "Quantum Computing split into leaves: <role>"`.

| Ticker | New paths |
|---|---|
| IONQ, RGTI, QBTS, QUBT, INFQ, QNT, XNDU, PSQL | `Quantum Computing / Processing Hardware` |
| HQ, QXL | `Quantum Computing / Software & Cloud` |
| LAES, ARQQ | `Quantum Computing / Post-Quantum Cryptography` |
| BTQ | `Quantum Computing / Post-Quantum Cryptography`, `Fintech & Crypto / Crypto / Infrastructure` |
| QNC | `Quantum Computing / Post-Quantum Cryptography`, `Cybersecurity / Data Security` |

Example:

```bash
uv run python -m src.themes.retag --ticker BTQ \
  --reason "Quantum Computing split into leaves: post-quantum cryptography for blockchain" \
  --paths "Quantum Computing / Post-Quantum Cryptography" "Fintech & Crypto / Crypto / Infrastructure"
```

- [ ] **Step 6: Run the audit and the suite**

Run: `uv run python tools/audit_theme_tags.py && uv run python -m unittest discover -s tests`
Expected: audit exit 0; suite passes.

- [ ] **Step 7: Update the two docs that name the bare-L1 exception**

In `CLAUDE.md:434` and SKILL.md rule 2, change "currently `Quantum Computing` and `Singleton`" to "currently `Singleton` only". Change the `theme_taxonomy.py:148` docstring example to `Singleton`.

- [ ] **Step 8: Commit**

```bash
git add config/theme_taxonomy.yaml tests/test_theme_taxonomy.py src/themes/theme_taxonomy.py \
  CLAUDE.md .claude/skills/audit-theme-tags/SKILL.md data/ticker_themes.json data/theme_review_state.json
git commit -m "Split Quantum Computing into three leaves"
```

---

### Task 3: Empty the two Generalist leaves

**Files:**
- Modify: `config/theme_taxonomy.yaml:59-61` (Cybersecurity children), `:76-78` (Crypto children)
- Data: `data/ticker_themes.json`, `data/theme_review_state.json` (retag CLI only)

**Interfaces:**
- Produces: new leaves `Cybersecurity / Exposure Management`, `Cybersecurity / Managed Security Services` and `Fintech & Crypto / Crypto / Digital Asset Treasury`. Both `Generalist` leaves stay in the taxonomy with zero tickers (Decision 3).

- [ ] **Step 1: Add the three L2s**

Add `"Exposure Management"` and `"Managed Security Services"` to the Cybersecurity children list. Add `"Digital Asset Treasury"` to the Crypto children list. Keep `"Generalist"` in both lists. Add a YAML comment above each Generalist entry: "Kept for legacy_aliases and market_history; holds no tickers."

- [ ] **Step 2: Verify each mapping, then retag**

The table below is the proposal. A row marked **verify** needs a web check of the company's current business before the write. If the check disagrees, use the most specific path that fits, or `Singleton`. Never write a `Generalist` path. Keep every non-Generalist path a ticker has. Use `--reason "Generalist leaf emptied: <one-line business>"`.

| Ticker | Proposed Cybersecurity path |
|---|---|
| QLYS, RPD, TENB | `Exposure Management` |
| CHKP, ATEN, AKAM, NET, CSCO | `Network` |
| CVLT | `Data Security` |
| GEN | `Endpoint` (Norton) — **verify** |
| CYCU, HUBC | `Managed Security Services` — **verify** |
| BB | **verify** (secure communications after the Cylance sale): `Data Security` or `Endpoint` |
| CLBT | **verify** (digital forensics): `Data Security` or `Singleton` |
| DVLT | **verify**: drop the cyber path if security is not a material revenue line; keep `AI / Software & Analytics` |
| VGNT | **verify** (no profile in the cache) |

| Ticker | Proposed Crypto path |
|---|---|
| BITF, CORZ, IREN, WULF, IOND, APLD | `Mining` (keep their `AI / Data Center / Cloud & Hyperscalers` path) |
| COIN, HOOD | `Exchanges & Brokers` |
| BMNR, SBET, PURR, SDEV, SKYA, CYPH | `Digital Asset Treasury` — **verify** each one holds a crypto treasury as its main business |
| MI, SRXH, ZSTK | **verify**: the cached profiles describe an art platform, an AI platform and pharma distribution, so the crypto tag may be stale |

- [ ] **Step 3: Confirm both Generalist leaves are empty**

Run:
```bash
uv run python -c "import json;t=json.load(open('data/ticker_themes.json'));print([k for k,v in t.items() if any(p.endswith('Generalist') for p in v)])"
```
Expected: `[]`

- [ ] **Step 4: Run the audit and the suite**

Run: `uv run python tools/audit_theme_tags.py && uv run python -m unittest discover -s tests`
Expected: exit 0; suite passes. `tests/test_vars_grouping.py` uses `Cybersecurity / Generalist` in a fixture and still passes, because the node remains.

- [ ] **Step 5: Commit**

Put each verified decision in the commit body.

```bash
git add config/theme_taxonomy.yaml data/ticker_themes.json data/theme_review_state.json
git commit -m "Empty the Cybersecurity and Crypto Generalist leaves"
```

---

### Task 4: The tag-health exporter

**Files:**
- Create: `src/themes/tag_health.py`
- Create: `tests/test_tag_health.py`
- Modify: `config/settings.py` (add `TAG_HEALTH_FILE = DATA_DIR / "tag_health.json"`)

**Interfaces:**
- Consumes: `price_data: Mapping[str, pd.DataFrame]`, the `data/price_daily.pkl` shape: one frame per ticker with lowercase `close` and `volume` and a date index. `SPY` must be present: its index is the session calendar. Also `themes: Mapping[str, list[str]]`.
- Produces:
  - `@dataclass(frozen=True) class TagHealthParams` with fields `corr_window: int`, `min_returns: int`, `liquid_dollar_vol: float`, `coverage_dollar_vol: float`, `misfit_corr: float`, `candidate_corr: float`, `candidates_per_leaf: int`, `untagged_limit: int`, `move_window: int`, `vol_window: int`, and a `from_config(cls, cfg: Mapping) -> TagHealthParams` classmethod.
  - `daily_returns(price_data, sessions: int) -> pd.DataFrame`: sessions × tickers on the SPY calendar.
  - `leave_one_out_corr(returns: pd.DataFrame, members: list[str], min_returns: int) -> dict[str, float]`: empty when fewer than 3 members have `min_returns` valid returns. Task 5's calibration script reuses both helpers.
  - `build_tag_health(price_data, themes, params: TagHealthParams) -> dict`
  - `export_tag_health(path: Path = TAG_HEALTH_FILE) -> Path`. It loads `PRICE_DATA_FILE`, the tag file and `CONFIG["tag_health"]`, then writes the JSON (indent 1, numbers rounded to 4 places). `build_tag_health` puts `dataclasses.asdict(params)` in `params`; `export_tag_health` replaces that with a copy of the whole `CONFIG["tag_health"]` mapping, so the keys only the audit reads (`max_leaf_members`, `dead_sessions`) travel with the file. `from_config` ignores those keys.
  - The payload shape, which Tasks 5 and 6 read:

```json
{"date": "2026-12-10",
 "params": {"corr_window": 63, "...": "..."},
 "tickers": {"LAES": {"stale_sessions": 0, "close": 3.37, "dollar_vol": 69300000.0}},
 "leaves": {"Quantum Computing / Post-Quantum Cryptography": {
     "n": 4, "n_with_data": 4, "n_liquid": 3, "median_corr": 0.71,
     "corr": {"LAES": 0.81, "QNC": 0.12},
     "r5_median": 0.70, "vol21_prior": 1.10, "move_z": 4.5,
     "candidates": [["IONQ", 0.74]]}},
 "untagged_liquid": [["XYZ", 125000000.0]]}
```

The definitions are fixed here, because Tasks 5 and 6 depend on them:

- `tickers`: every tagged ticker that has price data. A tagged ticker with no frame is left out; the audit treats it as `[DEAD]`. `stale_sessions` is the number of SPY sessions after the ticker's last bar.
- `dollar_vol`: the 20-session mean of `close * volume`. A ticker is liquid when it is `>= liquid_dollar_vol`.
- Leaves: every distinct path except `Singleton` and `Uncategorized`.
- `corr`: computed only when a leaf has at least 3 members with `min_returns` valid daily returns inside the last `corr_window` sessions. Each member's value is the Pearson correlation of its daily returns with the daily median return of the leaf's other members. Without 3 such members, `median_corr` is `null` and `corr` is `{}`.
- `candidates`: tickers that are not members of the leaf, are liquid at `coverage_dollar_vol`, and correlate with the full leaf median at `>= candidate_corr`. The best `candidates_per_leaf`, by correlation, descending.
- `r5_median`: the median `move_window`-session return of the members.
- `vol21_prior`: the annualized standard deviation of the leaf's median daily return over the `vol_window` sessions that end `move_window` sessions ago. It ends there so that the move does not raise its own volatility.
- `move_z`: `r5_median / (vol21_prior * sqrt(move_window / 252))`, or `null` when `vol21_prior` is 0 or missing.
- `untagged_liquid`: price-data tickers with no tag entry and `dollar_vol >= coverage_dollar_vol`. The top `untagged_limit` by dollar volume.

- [ ] **Step 1: Write the failing tests**

Build synthetic frames from seeded numpy returns: one shared factor plus noise per ticker, 120 sessions, and `SPY`. The tests:

```python
def test_members_of_a_cohesive_leaf_correlate_and_an_unrelated_member_does_not(self):
    # leaf L: A, B, C share factor f; D is independent noise
    leaf = build_tag_health(px, themes, P)["leaves"]["Space / Launch"]
    self.assertGreater(min(leaf["corr"][t] for t in "ABC"), 0.6)
    self.assertLess(abs(leaf["corr"]["D"]), 0.3)

def test_a_leaf_with_two_members_with_data_has_no_correlation(self):
    leaf = out["leaves"]["Space / Infrastructure"]   # 3 tagged, 1 has no frame
    self.assertEqual((leaf["n"], leaf["n_with_data"], leaf["median_corr"], leaf["corr"]),
                     (3, 2, None, {}))

def test_a_ticker_in_two_leaves_is_scored_in_each(self):
    self.assertIn("A", out["leaves"]["Space / Launch"]["corr"])
    self.assertIn("A", out["leaves"]["Robotics / Service Robots"]["corr"])

def test_a_tagged_ticker_without_prices_is_absent_from_tickers(self):
    self.assertNotIn("GONE", out["tickers"])

def test_stale_sessions_counts_spy_sessions_after_the_last_bar(self):
    # frame for OLD ends 7 sessions before SPY's last bar
    self.assertEqual(out["tickers"]["OLD"]["stale_sessions"], 7)

def test_an_untagged_ticker_that_moves_with_the_leaf_is_a_candidate(self):
    # E is untagged, liquid, and shares factor f
    self.assertEqual(out["leaves"]["Space / Launch"]["candidates"][0][0], "E")
    self.assertIn("E", [t for t, _ in out["untagged_liquid"]])

def test_one_bad_bar_does_not_move_the_leaf_median(self):
    # multiply B's close by 17 on one day, then restore it the next day
    self.assertGreater(leaf_bad["corr"]["A"], 0.6)
    self.assertGreater(leaf_bad["corr"]["C"], 0.6)

def test_vol21_prior_ends_before_the_move_window(self):
    # add a +50% jump to every member in the last 5 sessions only
    self.assertAlmostEqual(jumped["vol21_prior"], base["vol21_prior"], places=6)
```

- [ ] **Step 2: Run them and see them fail**

Run: `uv run python -m unittest tests.test_tag_health -v`
Expected: FAIL with `ModuleNotFoundError: src.themes.tag_health`.

- [ ] **Step 3: Implement `src/themes/tag_health.py`**

Build one returns matrix (sessions × tickers) on the SPY calendar with `pct_change`. Compute each leaf's median row-wise with `nanmedian`. Compute candidates for all leaves in one standardized matrix product, not in a loop over tickers. The module docstring says why the file exists: the cloud audit routine has no price data. Comments explain only why: the leave-one-out median, and the prior-window volatility.

- [ ] **Step 4: Run the tests and see them pass**

Run: `uv run python -m unittest tests.test_tag_health -v`
Expected: PASS (8 tests)

- [ ] **Step 5: Commit**

```bash
git add src/themes/tag_health.py tests/test_tag_health.py config/settings.py
git commit -m "Add the tag-health exporter for leaf co-movement and liquidity"
```

---

### Task 5: Calibrate the co-movement thresholds and wire the step

**Files:**
- Create: `tools/calibrate_tag_health.py`
- Modify: `config/workflow_config.yaml` (new `tag_health:` block)
- Modify: `run_daily_workflow.py` (step 8b, after step 8 at line 231)
- Modify: `CLAUDE.md` (pipeline step 8, Key Data Stores table, Theme Taxonomy audit paragraph)

**Interfaces:**
- Consumes: `daily_returns`, `leave_one_out_corr`, `export_tag_health` (Task 4).
- Produces: the config block that Task 6 reads through the payload's `params`:

```yaml
tag_health:
  corr_window: 63
  min_returns: 40
  liquid_dollar_vol: 2000000
  coverage_dollar_vol: 10000000
  misfit_corr: <from Step 2>
  candidate_corr: <from Step 2>
  candidates_per_leaf: 5
  untagged_limit: 50
  move_window: 5
  vol_window: 21
  max_leaf_members: 30
  dead_sessions: 20
```

- [ ] **Step 1: Write `tools/calibrate_tag_health.py`**

The script loads `data/price_daily.pkl`, or with `--yfinance` downloads 6 months of daily bars for every tagged ticker plus SPY. For every leaf member with data, it computes two values:
- the leave-one-out correlation with its own leaf (as in Task 4);
- the correlation with the median of one randomly chosen other leaf (seed 0).

It prints the 5th, 25th, 50th, 75th and 95th percentiles of both distributions.

- [ ] **Step 2: Run it and set the thresholds**

Run: `uv run python tools/calibrate_tag_health.py --yfinance` (local runs have no `price_daily.pkl`; see the memory note on PYTHONPATH if imports fail)

Set:
- `candidate_corr` = the 95th percentile of the random-leaf distribution. A non-member above it moves with the leaf more than 95% of random pairings do.
- `misfit_corr` = the 50th percentile of the random-leaf distribution. A member under it moves with its own leaf no more than a typical random leaf does.

Round both to 2 places. Record both distributions, the date and the data source in a dated paragraph in CLAUDE.md's Theme Taxonomy section, in the repo's "measured on <date>" style. If the two distributions overlap so much that the 95th random percentile is above the median own-leaf value, stop and report to the user: the check would not separate members from non-members.

- [ ] **Step 3: Add step 8b to the workflow**

After step 8:

```python
run_step("8b. Export tag health (leaf co-movement, liquidity)",
         export_tag_health, critical=False)
```

`daily-screening.yml` already commits `data/` (`git add reports/ data/ docs/data/`), so the file ships with no workflow change.

- [ ] **Step 4: Run the exporter once locally against the calibration data and check the result**

Run: `uv run python -c "from src.themes.tag_health import export_tag_health; print(export_tag_health())"` (with a `price_daily.pkl` present, or skip this step and say so)
Expected: `data/tag_health.json` exists. `Quantum Computing / Post-Quantum Cryptography` has `n` 4. No leaf has `n` over 0 under a `Generalist` path.

- [ ] **Step 5: Update CLAUDE.md**

- Add step 8b to the Data Flow list.
- Add a `data/tag_health.json` row to Key Data Stores: "per-leaf co-movement, liquidity and candidates for the tag audit (committed; rewritten each run)".
- Name the file in the Theme Taxonomy audit paragraph.

- [ ] **Step 6: Run the suite and commit**

Run: `uv run python -m unittest discover -s tests`
Expected: PASS

```bash
git checkout -- docs/data/
git add tools/calibrate_tag_health.py config/workflow_config.yaml run_daily_workflow.py CLAUDE.md
git commit -m "Calibrate leaf co-movement thresholds and export tag health daily"
```

Do not commit a locally generated `data/tag_health.json`; the daily run writes the first one.

---

### Task 6: Four new audit checks

**Files:**
- Modify: `tools/audit_theme_tags.py`
- Modify: `tests/test_audit_theme_tags.py`

**Interfaces:**
- Consumes: the Task 4 payload; `max_leaf_members`, `dead_sessions` and `misfit_corr` from its `params` block (Task 4 `export_tag_health` copies the whole config block there).
- Produces: new pure functions, each tested on its own:
  - `load_tag_health(path: Path) -> dict | None`
  - `check_generalist(themes) -> list[tuple[str, str]]`: `(ticker, path)` for each path whose last segment is `Generalist`.
  - `check_leaf_size(health) -> list[tuple[str, int, int]]`: `(leaf, n, n_liquid)` when `n > max_leaf_members` or `n_liquid < 3`.
  - `check_dead(themes, health) -> list[tuple[str, int | None]]`: `(ticker, stale_sessions)`. `None` means the ticker has no price data at all.
  - `check_cohesion(health) -> tuple[list[tuple[str, str, float]], list[tuple[str, str, float]]]`: misfits `(leaf, ticker, corr)` with `corr < misfit_corr`, and candidates `(leaf, ticker, corr)`.
- New CLI flag: `--health-file` (default `data/tag_health.json`).

Severity: `[GENERALIST]`, `[SIZE]`, `[DEAD]` and `[COHESION]` never change the exit code. `[GENERALIST]` needs no health file, so it always runs. The other three need the file, and print one skip line in these exact forms:

- `[INFO] No tag_health.json found - skipping SIZE, DEAD and COHESION checks`
- `[INFO] tag_health.json is {n} days old (date {date}) - skipping SIZE, DEAD and COHESION checks`, when the file's `date` is more than 5 calendar days before today.

- [ ] **Step 1: Write the failing tests**

```python
def test_generalist_paths_are_flagged(self):
    self.assertEqual(audit.check_generalist({"X": ["Cybersecurity / Generalist", "AI / Software & Analytics"]}),
                     [("X", "Cybersecurity / Generalist")])

def test_a_leaf_over_the_cap_or_under_three_liquid_is_flagged(self):
    # health: leaf A n=31 n_liquid=20; leaf B n=5 n_liquid=2; leaf C n=5 n_liquid=3; max_leaf_members 30
    self.assertEqual(sorted(audit.check_leaf_size(health)),
                     [("A", 31, 20), ("B", 5, 2)])

def test_dead_lists_absent_and_stale_tickers(self):
    # tagged: GONE (no entry in health tickers), OLD stale 25, NEW stale 0; dead_sessions 20
    self.assertEqual(sorted(audit.check_dead(themes, health), key=str),
                     [("GONE", None), ("OLD", 25)])

def test_cohesion_splits_misfits_and_candidates(self):
    misfits, cands = audit.check_cohesion(health)   # misfit_corr 0.2
    self.assertEqual(misfits, [("L", "D", 0.05)])
    self.assertEqual(cands, [("L", "E", 0.74)])

def test_a_stale_health_file_skips_the_data_checks_and_exits_zero(self):
    # date 10 days old; also a Generalist tag present
    code, out = run_main(themes, union, health_date=ten_days_ago)
    self.assertEqual(code, 0)
    self.assertIn("tag_health.json is 10 days old", out)
    self.assertIn("[GENERALIST]", out)
    self.assertNotIn("[SIZE]", out)

def test_a_missing_health_file_skips_the_data_checks_and_exits_zero(self):
    code, out = run_main(themes, union, health_file=None)
    self.assertEqual(code, 0)
    self.assertIn("No tag_health.json found", out)
```

- [ ] **Step 2: Run them and see them fail**

Run: `uv run python -m unittest tests.test_audit_theme_tags -v`
Expected: FAIL with `AttributeError` on the new functions.

- [ ] **Step 3: Implement the functions and the printing in `main()`**

Follow the existing block style. Each block prints a count line and up to 20 items, and `[DEAD]` and `[GENERALIST]` print a ready-to-run retag command, as the `[BUG]` block does. Add the four tags to the module docstring's exit-code section as "never affect the exit code".

- [ ] **Step 4: Run the tests and the real audit**

Run: `uv run python -m unittest tests.test_audit_theme_tags -v && uv run python tools/audit_theme_tags.py`
Expected: tests PASS. The audit exits 0 and prints the skip line, because no `tag_health.json` exists yet.

- [ ] **Step 5: Commit**

```bash
git add tools/audit_theme_tags.py tests/test_audit_theme_tags.py
git commit -m "Audit leaf size, Generalist use, dead tags and co-movement"
```

---

### Task 7: Audit skill and routine rules

**Files:**
- Modify: `.claude/skills/audit-theme-tags/SKILL.md`
- Modify: `.claude/routines/theme_tag_audit.md`
- Modify: `CLAUDE.md` (Theme Taxonomy section: the weekday routine paragraph)

**Interfaces:**
- Consumes: the four check names from Task 6, `data/tag_health.json` fields from Task 4, and `retag --remove` from Task 1.

- [ ] **Step 1: Phase 1 table**

Add four rows to the severity table:
- `[GENERALIST]`: move the ticker to a specific leaf; Phase 4 rules.
- `[SIZE]`: input to the new leaf-split phase.
- `[DEAD]`: web-check delisting or rename. A renamed ticker gets the old paths under the new symbol, then `--remove` on the old one. A delisted ticker gets `--remove`. Cap: 10 per run.
- `[COHESION]`: misfits go to Phase 3 (a likely stale or wrong tag); candidates go to Phase 5.

- [ ] **Step 2: Phase 4 rule**

Add: "If a new ticker fits a narrative that has 3 or more listed peers but no leaf, propose the leaf (Phase 4b). Never write a `Generalist` path." Confirm that rule 2 of the L1/L2/L3 table names only `Singleton` as a valid bare L1 (Task 2 changed it).

- [ ] **Step 3: New Phase 4b, leaf split (capped at one leaf per run)**

- Pick the leaf: a `[SIZE]` leaf over 30 members, or a leaf whose `median_corr` is under `misfit_corr`. Rotate, and skip a leaf split within the last 30 days (`data/theme_review_state.json` reasons with a `Leaf split:` prefix are the trail).
- Propose two or more child leaves, each of which a web check confirms has at least 2 real members.
- Edit `theme_taxonomy.yaml` and retag every member in the same PR, with reason prefix `Leaf split:`.
- Do not split a leaf that is large but cohesive, for example `Metals & Mining / Gold`: a high `median_corr` means the basket already moves as one.

- [ ] **Step 4: Phase 5 changes**

- Focus selection: the top 2–3 L1s by radar boosted score, **plus** the leaf with the highest `move_z` in `data/tag_health.json` when its L1 is not already in focus. Explain why in one sentence: the radar ranks slowly and missed the November post-quantum move.
- The cross-listing shortlist reads `candidates` first. The existing rule stays: cross-list only on a distinct, material revenue line, verified on the web. A high correlation alone never earns a tag.
- Roster-gap sweep: replace "close < $3 or < ~$10M/day dollar volume" with "under about $2M/day dollar volume". Add one line: low-priced names are kept on purpose, because the post-quantum leaders were under $3 when they moved.
- Coverage sweep: classify up to 5 names a run from `untagged_liquid`, with the full Phase 4 rules. This counts toward the existing cap of about 10 writes.

- [ ] **Step 5: Anti-patterns**

Add:
- "Don't remove a tag because a stock is illiquid or cheap. Only `[DEAD]` tickers leave the file."
- "Don't re-add a `Generalist` path to fix a hard case: use the most specific leaf or `Singleton`."

- [ ] **Step 6: Routine prompt**

In `.claude/routines/theme_tag_audit.md` Step 3:
- add Phase 4b to the phase list;
- add `[DEAD]` removals (cap 10) and the coverage sweep (cap 5) to the summary;
- add "leaf splits" and "dead tags removed" to the PR-body bullets and to the Step 6 report counts.

In the Step 4 diff gate and the Step 5 `git add`, nothing changes: the same three tag files.

- [ ] **Step 7: Check the prose and commit**

Read each edited section once against the ASD-STE100 rules: sentences under 25 words, active voice, one instruction per sentence.

```bash
git add .claude/skills/audit-theme-tags/SKILL.md .claude/routines/theme_tag_audit.md CLAUDE.md
git commit -m "Teach the tag audit to split leaves and use tag health"
```

---

## Out of scope

- The theme explorer (5-session return against 21-session volatility, and 5D against 3M). It reads the restructured leaves, so it gets its own plan after this one ships.
- Disease-level Biotech leaves (for example Alzheimer's). Phase 4b proposes them one at a time when `[SIZE]` or `[COHESION]` points at `Biotech / Neuroscience`.
- Raising the 3-path cap.
- Splitting the `AI` L1. The explorer can show `AI`'s L2s as themes without a retag.

## Downstream check

No master-table or indicator column changes, and no name in CLAUDE.md's downstream lists changes. market_history reads each session's tags from that session's commit (`mh/tags.py`), so old sessions keep old paths. New leaves start new series in its archive. Decision 3 keeps every legacy alias target valid. State this in the PR description, as CLAUDE.md requires.
