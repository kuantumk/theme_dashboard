# Concepts

Shared domain vocabulary for this project — entities, named processes, and status concepts with project-specific meaning. Seeded with core domain vocabulary, then accretes as ce-compound and ce-compound-refresh process learnings; direct edits are fine. Glossary only, not a spec or catch-all.

---

## Themes and taxonomy

### Group move
Several fundamentally related stocks advancing together, rather than one name moving alone. Detecting group moves is the reason this project exists: a theme confirmed by many members is treated as more tradeable than an isolated breakout.

### Theme
A named trading narrative that a stock can belong to, written as a slash-delimited path through the taxonomy. A stock may carry several: it belongs to every narrative the market trades it on, each for a stated reason. Its first theme is its main narrative, the one the table views list it under.

### Taxonomy
The canonical, three-level tree of permitted themes. It is the schema: a theme path is valid only if it exists here, so the taxonomy — not the tag data — decides what may be written.

### L1
The top level of a theme path, naming the trading narrative a reader would recognize as a sector story. L1 is the level at which conviction is judged, because a narrative confirmed across several sub-themes is stronger than one confirmed in a single corner of it.
*Avoid:* ecosystem, family

### L2
The middle level of a theme path, naming a segment within its L1 narrative. An L1 that has any children must never be tagged without an L2 — a bare-L1 path on such an L1 is a tagging defect, not a coarse-but-valid tag.

### L3
The optional deepest level of a theme path, naming a specialty within its L2.

### Leaf
A complete theme path as stored against a ticker, at whatever depth it terminates. The leaf is the unit that gets scored and ranked; L1 figures are aggregates over leaves.

### Singleton
The tag for a stock with no genuine thematic peers in the covered universe — a deliberate terminal classification meaning "no group applies," distinct from not having been classified at all. Because it records a decision, a Singleton stays off the first-time-classification worklist and is revisited only by an evidence-based rescue pass that looks for peers who have since appeared.

### Uncategorized
A placeholder meaning classification has not happened yet. It carries no judgment, so a stock holding only this placeholder remains on the worklist until someone classifies it.

Singleton and Uncategorized differ in intent but are treated alike in one respect: neither counts as a real theme, so both yield to incoming human-curated tags where a genuine theme would be protected.

### Untagged
The status of a screened stock that has no usable theme yet — missing entirely, empty, or holding only the Uncategorized placeholder. Untagged stocks form the tag audit's worklist.

### Tag audit
The recurring review that keeps theme tags honest: repairing mechanical defects, reclassifying companies whose business has shifted, and classifying newly screened stocks. It is the only sanctioned path for changing an existing stock's tags, because tags are otherwise locked against automated overwrite.

---

## Screening

### Screener
One named pattern filter that selects stocks matching a specific setup. Screeners are independent and deliberately overlapping — each encodes a different trade idea, and a stock may pass several.

### Master table
The daily cross-sectional snapshot: every stock's indicators plus its rank relative to all other stocks that session. Screeners read from it, so a metric must be present here before any screener can filter on it.

### Screened union
The set of stocks passing at least one screener on a given session — the day's full list of names worth attention, regardless of which setup surfaced them.

### Universe
The set of stocks under consideration at a given pipeline stage, after that stage's own liquidity and price floors. Different stages deliberately use different universes: what is worth trading, what is worth scoring, and what is worth counting for breadth are three different questions.

---

## Metrics

### RS_STS%
A stock's relative strength expressed as a percentile against the broad-market benchmark — how strongly it has outperformed, ranked against every other stock rather than stated in absolute terms.

### VARS
Volatility-Adjusted Relative Strength: cumulative price change normalized by the stock's own average true range, minus the same figure for the benchmark, over a rolling window. Normalizing each leg by its own volatility before differencing is what makes the result comparable between a quiet large cap and a volatile small cap.

### ADR%
Average daily range as a percentage of price — how much room a stock typically travels in a session. It functions as a tradeability floor: a stock too quiet to reach a profit target is filtered out regardless of how strong its trend is.

### Composite
A per-stock blend of strength measures into one number, used so that ranking depends on several independent signals rather than any single one. Stocks missing an input receive a neutral value for it rather than being dropped.

### Tightness
How little a stock's recent closes moved, compared with how far a stock with its average daily range would normally drift over the same number of days. A reading of 0.25 means the closes covered about a quarter of their normal travel. The measure is scale-free, so a volatile small cap and a sleepy large cap compare directly, and it scales with the square root of the window so a three-day and an eight-day stretch are judged alike. Lower is tighter. It reads closes, not highs and lows: long wicks with tight closes are the equilibrium it looks for.

### Tight range
A stretch of three to ten sessions whose closes are tight, forming in a constructive place: in an uptrend, holding above a rising moving average, or at a prior swing low. Both parts are required. The shape alone is not enough, because the same quiet closes under a rising average resolve the other way. The marked state, and the count of such stocks within a theme, describe what a chart looks like now, not a prediction; it is displayed so a trader can watch for the breakout themselves.

---

## Radar

### L1 Radar
The screener-independent lens: it scores themes across every tagged stock, not just those passing a screener that day. Its purpose is early warning — a narrative can be strengthening before any member has met a momentum screen, and a screener-gated view is structurally blind to that. Its score is a slow one (27- and 100-session windows). This repo no longer ranks by it: the Themes Tickers tab, the daily report, Theme Viz and the SI HOT badge rank themes by the theme map's 5-session return. The score is still computed and published for the downstream repos that read it.

### Boost
The lift applied to a theme when several of its sibling sub-themes score well at the same time. It encodes sibling confirmation — a narrative firing in several places at once is more convincing than one firing in isolation — and it applies symmetrically, so broad weakness pushes a theme down as readily as broad strength lifts it.

---

## Market breadth

### Market breadth
How many stocks are participating in a move, as opposed to how far an index has traveled. Breadth is tracked because an index can rise on a handful of names while most stocks fall, a divergence price alone cannot show.

### Advance/decline
The count of stocks rising versus falling in a session — the raw input to breadth measures. The counted universe must include every listed issue, not just operating companies: narrowing it under-counts decliners in a selloff and biases every derived measure upward.

### McClellan oscillator
The difference between a fast and a slow moving average of net advances minus declines, measuring whether participation is improving or deteriorating.

### NASI
The running cumulative total of the McClellan oscillator, tracked for its shape and its momentum rather than its level. Its absolute value depends on an arbitrary starting point and on how the issue universe was chosen, so it is never comparable against another provider's figure — only its direction and its derived momentum are portable.

---

## Earnings pivot

### Episodic pivot
A setup where an earnings release resets a stock's trajectory, producing a large gap and a sustained move rather than a one-day reaction. Abbreviated EP.

### EP scan
The search for stocks gapping on earnings or another real catalyst that also satisfy the setup's structural preconditions. It cannot be backfilled — it depends on live pre- and post-market pricing that no longer exists after the fact. This repo ran it twice a day until 2026-10-20; it now lives in the `ep-scan` skill in the winner_research repo.

### RVol at time
Volume so far today compared with volume by the same point in previous sessions, rather than against a whole-day average. The time-of-day alignment is the point: an hour into the session, total daily volume is not yet a meaningful comparison.

The anchor the count starts from is part of the definition, not an implementation detail. Counting from the pre-market open gives a different number at every hour than counting from the regular open, and a vendor column carrying this name may be anchored somewhere else again — so the anchor is stated wherever the figure is shown.

---

## Tape pressure

### Tape pressure
Which side of a session-appropriate reference price a stock trades on, reported only for stocks trading on unusual participation for that time of day. Both halves are quantities the feed states plainly — a price against a reference, and a volume against the same stock's own history — rather than an inference about who initiated each trade.

The reading carries no memory. Every poll recomputes it from the current price and the current volume ratio, so it describes the market now rather than the session so far. An accumulated form of it was retired: each observation carried a small constant bias particular to the stock on top of the directional signal, and because the bias grew with the number of observations while the signal stayed bounded by the day's move, a long enough accumulation reported the bias instead of the tape.

### Session state
Which window a market is trading in — pre-market, regular session, after hours, or closed — taken from the feed's own report rather than from a clock. It is the unit that selects both the reference price and the participation floor, so the two are never chosen apart. A window the feed names but the tools carry no rules for counts as closed: a reference and a floor written for a different window are worse than no reading at all.

### Reference price
What a stock's direction is measured from, which differs by session state: the previous close before the open, the open or the previous close during the session, the regular close after it, and the price 24 hours ago in a market that never closes. Two references can be live at once, so a direction means nothing unless the reference is named beside it.

### Strong tape / weak tape
The two columns a market's stocks are split into: those trading above a reference and those trading below one. The two tests are independent, so a stock above one live reference and below another appears in both columns — that double reading is the intended one, not a conflict to resolve. A stock sitting exactly on its reference, or one whose participation fails the floor, appears in neither.

### Relative-volume gate
The filter deciding which stocks are worth displaying, as distinct from which are worth polling. It exists for the reader's attention rather than for throughput, and it is the only way onto the board: no price move admits a stock on its own, however far it has run. Its floors are set per session state, and its configuration keys still carry the `in_play_` prefix of the retired gate they replaced.

### Coverage
The share of polled stocks that produced a usable relative-volume reading. It is the health signal for the whole board — a collapse in coverage means the inputs have broken, which is otherwise indistinguishable from a quiet market — so it is published beside the columns rather than logged.

It answers whether readings exist, not whether they are current. A stalled source scores every stock and leaves coverage untouched, so the two signals are published together rather than one standing for both.

### Stalled source
A source that keeps answering, with plausible figures that have stopped changing. It is a separate failure from one that errors, returns nothing, or returns blanks, and it is the hardest of them to see: every check that keys off an absent value passes. No single response reveals it — only two readings far enough apart to be comparable do.

Where the figure feeds a ratio whose other half advances with the clock, a stalled source does not hold a board still, it empties one: every reading drifts below the threshold that admits it, one stock at a time. That reads as interest fading rather than as a fault, which is why the condition is named on screen rather than inferred from the board thinning.

### Warm-up
The background download that builds each instrument's volume history for the current session date. A date rollover clears old histories; new or changed instruments warm incrementally, while instruments with valid histories keep scoring. A ticker stays excluded until its own history is ready. Warm-up is reported as a distinct cause of an empty board: it is neither a broken feed nor a quiet market.

---

## Dashboard

### Time travel
The ability to view any tab as it stood on an earlier session, selected from a rolling retention window. Every session in the window is rebuilt from source data on each run rather than appended to, so a newly added metric appears across the whole history at once instead of accruing forward.

### Entry-ready
The state marking a stock as being at a low-risk entry point right now — contracted range plus proximity to a moving-average rail. It is a timing signal layered on top of theme and strength, answering "is this actionable today" rather than "is this a good stock."

### Zone map
The picture on the four Viz tabs. Each ticker sits at two distances, both in daily ATR: across, the close against the daily EMA20; up, the close against the weekly EMA20. The position sorts each name into one of seven states, and the names are then grouped by leaf.

### Buy area
On the zone map, the daily band (−0.5 to +2 ATR from the daily EMA20) with the weekly between 0 and +4 ATR. It is a display zone, not a measured signal: no forward return has been tested for it.

---

## Flagged ambiguities

- **ecosystem** and **family** were both used for the top level of the theme hierarchy, in the radar and the VARS tab respectively. These are one concept: **L1**. The retired names must not reappear in code, config, UI, or docs.
- **Theme** and **leaf** are related but distinct: a theme is the narrative, a leaf is the full stored path that names it at a given depth. Scoring operates on leaves.
- **Singleton** and **Uncategorized** are not interchangeable. Singleton is a decision that no group applies; Uncategorized means no decision has been made yet. Only the latter keeps a stock on the first-time-classification worklist.
- **Feed state**, **session state**, **warm-up state** and **source freshness** are four separate questions in the tape tools, and an empty board must say which one it is answering. A real-time data entitlement on a closed market is still a closed market; a board whose baselines are still downloading is neither of those things; and a stalled source is none of the three, because it is answering, in-session, and fully warmed.
- **ask hit**, **bid hit**, **position in spread**, **imbalance**, **delta** and **divergent** belonged to the retired trade-side classifier and no longer name anything the tape tools compute. Like **ecosystem** and **family**, they must not reappear in code, config, UI, or docs.
