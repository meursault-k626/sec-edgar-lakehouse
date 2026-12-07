# Sample: level-2 structure inside a long TODO

Restructuring of `sec_dw.md` TODO 2.6 (lines 1442–1590). **Wording and figures are
unchanged** — only the visual grammar moves. Two things are being proposed:

1. A **level-2 rule** — `# ---- LABEL ----` padded to 76 — to sit between the
   existing `# ====` level-1 banner and the bare `ALLCAPS LABEL.` run-in head.
2. **Normalized indent ladder** at 1 / 3 / 5 / 7, replacing the current block's
   drift out to column 13 under `NO_FX_SERIES`.

Proposed hierarchy, so each device means exactly one thing:

| Level | Device | Marks |
|---|---|---|
| 1 | `# ====` ×76 | A whole TODO, benchmark, or named guard |
| 2 | `# ---- LABEL ----` ×76 | A section inside a long TODO |
| 3 | `ALLCAPS LABEL.` run-in | A paragraph's topic sentence |
| 4 | `#   * item` at indent 3 | Block bullet |

---

## Before

The current block runs 150 lines with seven `ALLCAPS LABEL.` heads at the same
visual weight as the `TIER B:` / `TIER C:` / `TIER D:` heads nested beneath them,
and the tier-3 sub-list reaches indent 13.

```
# TODO 2.6: FX Normalization — put every fact on a USD footing WITHOUT destroying the
# as-filed number.
#
# Three tiers. FX touches the MINIMUM number of rows:
#   Tier 1  the filer already supplied a USD row for that fact -> use it, no FX.
#   Tier 3  no FX series for that currency -> leave the row untouched and non-USD.
#           Split this tier in two, because it holds two different problems:
#             NO_FX_SERIES    a real currency with no rate in ANY tier below. On
#                             daily series alone that is 25,511 rows across 13
#                             currencies — but READ ON before believing that number,
#
# WHICH RATE. `qtrs` already tells you the fact's type, so key the rate off it:
# GAP FILLING. FRED is business-daily. A fiscal year ending 2026-03-31 (a Saturday)
# QUOTE DIRECTION — the landmine. FRED names most series <foreign>US = foreign units
# CLOSING THE GAP — two more sources, each with a different rate quality.
# TIER B: FRED MONTHLY series. Six of the thirteen missing currencies have a monthly
# TIER C: HARD PEGS. A currency fixed to the dollar by central-bank decree needs no
# TIER D: ECB via Frankfurter (no key). PHP only — FRED has neither a daily nor a
```

Both problems are visible in that strip: `WHICH RATE.` and `TIER B:` are
indistinguishable in weight though one contains the other, and the `NO_FX_SERIES`
continuation lines have only ~48 columns left to work in.

---

## After

```
# ============================================================================
# TODO 2.6: FX Normalization — put every fact on a USD footing WITHOUT
# destroying the as-filed number.
# ============================================================================
#
# ---- THE THREE TIERS ------------------------------------------------------
#
# FX touches the MINIMUM number of rows.
#
#   TIER 1  the filer already supplied a USD row for that fact -> use it, no FX.
#           Alibaba files CNY *and* USD (its own translation); Elbit files USD
#           natively. Audited numbers beat anything you compute.
#
#   TIER 2  no USD row exists -> convert, into `value`, original pushed to
#           `value_raw`.
#
#   TIER 3  no FX series for that currency -> leave the row untouched and
#           non-USD. Split this tier in two, because it holds two different
#           problems:
#
#     NO_FX_SERIES    a real currency with no rate in ANY tier below. On daily
#                     series alone that is 25,511 rows across 13 currencies —
#                     but READ ON before believing that number, because tiers
#                     B, C and D exist precisely to shrink it, and they cover
#                     8 of the 13:
#                       tier B monthly  ARS 8,223 · COP 3,322 · CLP 3,281
#                                       · ILS 2,392 · TRY 1,467 · IDR 640
#                       tier C peg      AED 678
#                       tier D ECB      PHP 836
#                     What is left after all four tiers is 5 currencies, 4,672
#                     rows: PEN 3,259 · VND 861 · KZT 540 · BDT 10 · AFN 2.
#                     PEN alone is 70% of the residue, so "add a Peruvian sol
#                     source" is the single highest-value extension to this
#                     pipeline — see tier D's note on BCRP. Convertible in
#                     principle; no source wired up here.
#
#     NOT_A_CURRENCY  17 rows that pass the ^[A-Z]{3}$ regex but are not money:
#                     XRP 11 · ETC 2 · XUA 2 · BTC 2. These must NEVER be
#                     converted, no matter what source is added later.
#
#   Lumping them together means neither can be asserted on: a growing
#   NO_FX_SERIES count is a coverage gap worth chasing, while a growing
#   NOT_A_CURRENCY count means the unit filter needs tightening.
#
# ---- WHICH RATE -----------------------------------------------------------
#
# `qtrs` already tells you the fact's type, so key the rate off it:
#
#   qtrs == 0   a balance-sheet INSTANT -> period-end SPOT rate at `ddate`
#   qtrs >= 1   an income-statement FLOW -> AVERAGE of daily rates over the
#               trailing qtrs*3 months ending `ddate`
#
# That is IAS 21 / ASC 830. Using spot for a flow is wrong by several percent
# in a year when the currency moved. (Equity lines technically use HISTORICAL
# rates, which this dataset cannot support; that gap is why real translation
# differences land in OCI. Out of scope, but know it exists.)
#
# ---- GAP FILLING ----------------------------------------------------------
#
# FRED is business-daily. A fiscal year ending 2026-03-31 (a Saturday) has no
# observation, and an equi-join on `ddate` would silently DROP the fact —
# which looks identical to a company that does not exist. Carry the PRIOR
# business day's rate forward, never the next one: a forward-looking fill uses
# information that did not exist at the reporting date.
#
# ---- QUOTE DIRECTION — the landmine ---------------------------------------
#
# FRED names most series <foreign>US = foreign units per USD, but FOUR of the
# ones you need are quoted the other way. Normalize every series to
# FOREIGN-UNITS-PER-USD at load. Get this backwards on JPY and you are off by
# ~20,000x.
#
#   per-USD (divide)
#     JPY DEXJPUS · CNY DEXCHUS · CAD DEXCAUS · BRL DEXBZUS
#     SGD DEXSIUS · HKD DEXHKUS · MXN DEXMXUS · KRW DEXKOUS
#     MYR DEXMAUS · CHF DEXSZUS · TWD DEXTAUS · INR DEXINUS
#     SEK DEXSDUS · NOK DEXNOUS · DKK DEXDNUS · ZAR DEXSFUS
#
#   USD-per-unit (INVERT at load)
#     EUR DEXUSEU · GBP DEXUSUK · AUD DEXUSAL · NZD DEXUSNZ
#
# `datasets_dl.sh` also fetches DEXTHUS (Thai baht). It matches ZERO facts in
# this dataset, so it is downloaded and never used. Harmless, but the series
# list and the actual coverage should agree — drop it, or keep it and know why
# it is there. Check before deleting from the script: a later quarter may well
# bring THB filers.
#
# ---- COVERAGE -------------------------------------------------------------
#
# Measured on the 9,256,614 consolidated monetary facts (per-share rows
# already split out by TODO 2.5b):
#
#     USD                       8,847,032
#     non-USD                     409,582   of which
#       covered by the 20 series   384,054   93.77%
#       NO_FX_SERIES                25,511    6.23%
#       NOT_A_CURRENCY                  17    0.004%
#
# Do not substitute a near-miss series. There is no ARS series, and DEXVZUS is
# the Venezuelan bolivar, not the Argentine peso — a 20x error waiting to
# happen.
#
# ---- CLOSING THE GAP ------------------------------------------------------
#
# Two more sources, each with a different rate quality.
#
#   TIER B: FRED MONTHLY series. Six of the thirteen missing currencies have a
#   monthly OECD-style series, current through 2026-10 and quoted
#   foreign-per-USD like DEX*:
#
#     ARS ARGCCUSMA02STM   ·  COP COLCCUSMA02STM   ·  CLP CCUSMA02CLM618N
#     TRY CCUSMA02TRM618N  ·  ILS CCUSMA02ILM618N  ·  IDR CCUSMA02IDM618N
#
#   `datasets_dl.sh` fetches these into `data/raw/fx_monthly/`. 106
#   observations each from 2018-01, which covers every `ddate` in scope. Worth
#   19,320 facts.
#
#   These are MONTHLY AVERAGES, which is a genuine compromise: a `qtrs == 0`
#   instant wants a period-end SPOT rate, and a monthly mean is not one. Two
#   consequences to accept explicitly rather than hide:
#
#     * ARS is the worst case. Argentina ran three-figure annual inflation
#       across this window, so a monthly average applied to an annual flow
#       carries a large and unquantifiable error. The number is usable for
#       ranking; it is not a restatement.
#     * the same monthly figure applies to every day in its month, so two
#       filings with period ends three weeks apart get the identical rate.
#
#   This is why `fx_rate_quality` exists. Never let a MONTHLY_AVG row be read
#   as though it were DAILY_SPOT.
#
#   TIER C: HARD PEGS. A currency fixed to the dollar by central-bank decree
#   needs no series at all — just the published parity. In this dataset
#   exactly one gap currency qualifies:
#
#     AED  3.6725 AED/USD   UAE Central Bank, fixed since November 1997
#
#   Verified against live rates: AED prints at exactly 3.6725, not a rounded
#   market quote. 678 facts.
#
#   Do NOT extend this list casually. HKD looks pegged but is a BAND (measured
#   7.78 to 7.84 across 2023-2026), so it must keep its daily series — a
#   hardcoded 7.8 would be wrong by up to 0.5%. The test for a hard peg is
#   that the rate does not move at all, not that it moves a little. Other true
#   pegs (SAR 3.75, QAR 3.64, PAB 1.00) have no facts here; add them the same
#   way if a later quarter brings them.
#
#   TIER D: ECB via Frankfurter (no key). PHP only — FRED has neither a daily
#   nor a monthly series for it, but Frankfurter spans 2017-12-29 to
#   2026-11-23. 836 facts, all PLDT Inc., converting 100%. Its payload is a
#   date-keyed MAP, not an array, so it needs its own loader (TODO 2.6g).
#
# ---- WHAT REMAINS UNCONVERTED ---------------------------------------------
#
# Measured: 4,727 facts, 1.15%.
#
#     PEN 3,259 · VND 861 · KZT 540 · BDT 10 · AFN 2       = 4,672, no source
#     plus ~55 facts in COVERED currencies whose `ddate` predates that
#     series' FRED history (CAD · CNY · HKD · EUR · ARS · BRL · AUD)
#
# Only the first group is a real limit. The second shrinks as you pull more
# history: with `observation_start=2020-01-01` it is ~98 facts, with
# 2015-01-01 it is ~55. If you change that parameter, this line and the FINAL
# COVERAGE block below both move — which is the argument for asserting the SUM
# rather than hardcoding each tier.
#
# No free historical daily source was found for the first group.
# open.er-api.com carries all 166 currencies but serves LATEST rates only,
# which is useless for a historical join. PEN is the biggest remaining gap at
# 3,259 facts (Credicorp, Intercorp Financial, Cementos Pacasmayo, Auna) and
# would need Peru's central bank (BCRP), which publishes daily but has no
# clean JSON endpoint.
#
# ---- FINAL COVERAGE -------------------------------------------------------
#
# Measured end to end:
#
#     NATIVE_USD      8,847,032      no conversion needed
#     DAILY_AVG         261,523      flows, trailing average of daily rates
#     DAILY_SPOT        122,481      instants, period-end daily rate
#     MONTHLY_AVG        19,320      tier B
#     PEGGED                678      tier C
#     ECB_DAILY_*           836      tier D
#     NO_FX_SERIES        4,727      genuinely unconvertible here
#     NOT_A_CURRENCY         17      must never convert
#
#   -> 404,838 of 409,582 non-USD facts = 98.84% (was 93.74% on daily alone)
#      and the eight lines sum to 9,256,614, the whole monetary stream.
#
#   On that NO_FX_SERIES 4,727: 4,672 are the 5 currencies NO tier covers
#   (PEN/VND/KZT/BDT/AFN). The remaining ~55 are facts whose currency IS
#   covered but whose `ddate` predates the series history you downloaded, so
#   the join finds no rate. That part moves with `observation_start` in
#   datasets_dl.sh — pull more history and it shrinks toward 4,672. A download
#   parameter, not a data limit.
#
#   !!! DO NOT WRITE 5,606 HERE !!!  That is the number you get before tier D
#   runs. It still contains PHP's 836 facts, so listing it alongside
#   ECB_DAILY_* 836 counts PHP twice and the column sums to 9,257,450 against
#   a stream of 9,256,614 — an 836-row overcount. Two cross-checks catch it:
#   the lines must sum to `facts_monetary.count()`, and
#   409,582 - 4,727 - 17 = 404,838, which is the converted total on the last
#   line. Tier-by-tier tallies are easy to double-count as you add tiers;
#   assert the sum instead of eyeballing it.
```

---

## What changed, and why

**A level-2 rule now exists.** `# ---- LABEL ----` is visually lighter than the
`# ====` banner but heavier than a run-in head, so `WHICH RATE` and `TIER B:` no
longer compete. `TIER B/C/D` demote to indent-3 run-ins *inside* `CLOSING THE GAP`,
which is where they belong — they are the two extra sources that section announces.

**Indent ladder is 1 / 3 / 5 / 7.** `TIER 1/2/3` sit at 3, their sub-cases
(`NO_FX_SERIES`, `NOT_A_CURRENCY`) at 5 with text at 21. The old block put those at
13 with text at 29, leaving 48 columns; now there are 56, and the currency runs fit
two per line instead of wrapping awkwardly.

**`ECB_DAILY_*` moved up into the FINAL COVERAGE block.** It was stranded below
`NOT_A_CURRENCY`, after a 12-line indented footnote — so the eight lines the text
says "sum to 9,256,614" could not be read as a column. They can now.

**The 5,606 warning became a `!!! ... !!!` flag** and moved out of the nested
footnote to the section's end. The doc already uses that device twice (lines 1273,
2056 area) for exactly this: a mistake you make while writing *this* code.

**`~98` corrected to `~55`.** The prose above it says ~55 at the 2015 start and ~98
at 2020; the footnote asserted ~98 while the line above said ~55. Flagging rather
than silently fixing — confirm which `observation_start` the measured 4,727 came
from before this lands in the real file.

---

## Doc-wide version of the same idea

If the rule works for you, the other long TODOs that would take it (each has 4+
run-in heads at one level): **2.2b** (sector join), **2.5** (the big filter),
**3.2** (metric pivot), **5.1** (dim_date), **5.3** (SCD2). The three mechanical
normalizations are independent of it: 8 banners at width 78 → 76, two `→` → `->`,
and line-start bullets `-`/`*` → `*`.
