# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this repo is

A **guided learning project**, not a production pipeline. `sec_dw.md` is a ~4,900-line
spec that walks the reader through building a Medallion-architecture lakehouse
(Bronze → Silver → Gold → Kimball star) in PySpark over 7 quarters of SEC EDGAR
Financial Statement Data Sets. The reader implements it in `_pyspark_sec.ipynb`.

**The single most important thing to know:** `sec_dw.md` contains 226 deliberate
`______` blanks across 198 lines. They are the exercise. **Never fill them in unless
explicitly asked.**
Adding or correcting prose, figures, comments and warnings around them is normal work;
completing them is destroying the point of the document.

## Which files are live

| Path | Status |
|---|---|
| `sec_dw.md` | **The spec.** Tracked, 150 TODOs, Milestones 1–6, 5 mermaid ERDs. Edit this. |
| `sec_edgar_project_plan.md` | **Superseded.** Untracked, 75 TODOs, no Milestone 5, no ERDs. An earlier draft — do not edit, do not cite. |
| `_pyspark_sec.ipynb` | The reader's implementation, filled in milestone by milestone. |
| `_EDA.ipynb` | Exploratory work behind the §4 reconnaissance numbers. |
| `datasets_dl.sh` | Downloads raw data. Note its §2 listing inside `sec_dw.md` can drift from the real script — they are maintained separately. |
| `notes/` | **gitignored.** Three course notebooks (`clean-data-w-pyspark`, `pyspark-101`, `big-data-fundamentals`) that the `READ FIRST:` pointers in each TODO cite by chapter and section. |
| `data/`, `eda_data/` | gitignored and regenerable, but 5.8 GB (`raw` 5.2G, `bronze` 562M) and hours of download. Never delete. Silver/Gold are not built yet. |

## Commands

```bash
uv venv && uv pip install -r requirements.txt     # Python 3.12, OpenJDK 17
bash datasets_dl.sh                                # needs FRED_API_KEY; reads .env
```

There is **no test framework**. Verification is the `assert` blocks under
"Self-Check Assertions" at the end of each milestone in `sec_dw.md`, run inline.

### Running PySpark outside an activated venv

Pin both interpreter variables, or the worker can pick up a different system Python
and die with `PYTHON_VERSION_MISMATCH` partway through a job:

```bash
export PYSPARK_PYTHON=/home/mothma/sec-edgar-lakehouse/.venv/bin/python
export PYSPARK_DRIVER_PYTHON=$PYSPARK_PYTHON
```

This bites specifically on `spark.createDataFrame()` over a local Python list, which
is the first thing that spawns a Python worker. Local runs want
`spark.driver.memory` ≥ 4g and a `spark.local.dir` with room to spill; 24.7M rows
will not fit in 8 GB RAM without disk.

## Architecture

The layer boundaries are where the design decisions live. Each milestone ends with a
mermaid ERD of what it leaves on disk — read those first for orientation.

**Bronze (M1)** — explicit `StructType` over wildcard multi-quarter TSV, plus a
dead-letter quarantine. `num` + `num_rejected` must equal the raw `num.txt` line
count; that identity is the proof the split lost nothing.

**Silver (M2)** — stays long, keeps every tag. The one structural move is splitting
the single `num` stream **three ways by unit type**, because the three kinds of number
cannot share an FX rule: `financial_facts` (monetary, converted to USD),
`per_share_facts` (native currency, **never** converted), `share_counts` (unitless).
The discriminator is `tag.txt`'s `datatype`, which is the only reason `tag.parquet`
earns its place in Bronze.

FX runs in four tiers (FRED daily → FRED monthly → hard pegs → ECB/Frankfurter) into
`fx_rates.parquet`, keyed on `(uom, ddate, qtrs)`. That three-part key is what
mechanically enforces spot-rates-for-instants and average-rates-for-flows (IAS 21 /
ASC 830) — the accounting rule lives in the grain, not in a conditional.

**Gold (M3)** — two tables, metrics become columns. `fact_financials` is one row per
`(cik, ddate)` with 28 measures and 12 derived ratios. Deliberately not fully
Kimball-compliant: joins on natural key `cik`, no `dim_date`, flows and instants share
a row. All three gaps are closed in M5.

**Star (M5)** — SCD2 company dimension, conformed `dim_date`/`dim_filing`/`dim_metric`,
grain-separated facts, plus a long fact for drill-down. `sector` and `industry` are
pure functions of `sic`, which is already in `SCD2_ATTRS`, so they inherit
point-in-time correctness for free — this is why the SIC hierarchy is flattened into
the dimension rather than snowflaked into a `dim_sic`.

## Traps that will silently corrupt results

These are documented at length in `sec_dw.md`; this is the index.

- **`ddate` is a `StringType` (`"20250930"`), not a date.** Joining it to a `DateType`
  does not raise — Spark casts, fails, yields null, and every FX conversion is skipped
  while `value_source` still reports `AS_FILED`.
- **`segments IS NULL` AND `coreg IS NULL`** are both required. 58.2% of `num` is
  segment detail; `coreg` is an independent second double-counting axis.
- **`tag.parquet` holds the same `(tag, version)` up to 7×** (one per quarter's zip).
  Any join to it without `dropDuplicates(["tag","version"])` fans facts out sevenfold.
- **`fy` identifies the filing, not the period it measures.** Group on `ddate`.
- **`row_number()`, never `rank()`**, for dedup — and make the ordering total
  (`filed` ties; add `accepted`, then a unique column).
- Per-share values carry a **bare currency** `uom` (`USD`, not `USD/shares`), so EPS
  passes a currency filter and would be FX-converted without the `datatype` split.
- **`qtrs` does not imply an annual form.** A 10-Q carries `qtrs=4` trailing-twelve-month
  rows and `qtrs=0` balance-sheet rows, so a `qtrs IN (0,4)` filter passes every
  quarterly filing through. `fact_financials` is annual-grain and needs an explicit
  `form_base IN ('10-K','20-F','40-F','10-KT')`; without it the table lands at ~79k rows
  instead of 32,227. 28,361 of 41,505 filings are 10-Qs.

## Working rules for this repo

**Never state a count, percentage or named example that was not derived from the data
in `data/`.** This document's credibility is its measured figures. Use a real parser
(`pyspark`, or `pyarrow.dataset` for quick reads) — not `awk` on TSV, which mis-splits
on quoted fields. If a figure cannot be reproduced, say so rather than restating it.

Several figures in `sec_dw.md` were wrong until measured — the row count, the coverage
denominator, the FX tier tallies, and three SCD2 change counts. Assume a stated number
is checkable, and check it before building on it.

**Coverage percentages in `sec_dw.md` are per distinct `cik`, not per row**, measured
over annual forms (`10-K`, `20-F`, `40-F`, `10-KT`). Dividing by the row count instead
makes every figure in the table look broken by ~22 points.

### Verified reference figures

Measured end-to-end; safe to cite without re-deriving.

| | |
|---|---|
| Bronze | `sub` 46,484 · `num` 24,674,920 · `tag` 621,166 · quarantine 1,151,682 (sum = 25,826,602 raw lines) |
| Silver | `filings_clean` 41,505 · `financial_facts` 9,256,614 · `per_share_facts` 456,979 · `share_counts` 598,032 · `fx_rates` 706,635 |
| Gold | `dim_company` 7,658 · `fact_financials` 32,227 rows / 50 cols, over 7,276 CIKs |
| Star | `dim_date` 16,802 · `dim_company_scd2` 9,267 versions over 7,658 companies · `dim_filing` 41,505 · `dim_metric` 28 · annual 24,017 · instant **31,411** · long 2,335,749 (1,470,760 at `is_latest_for_period`) |
| FX | `AS_FILED` 8,847,032 · `FX_DERIVED` 404,838 · `NO_FX_SERIES` 4,727 · `NOT_A_CURRENCY` 17 → 98.84% of non-USD converted |
| SIC | 403 distinct codes in the filings, all covered by the 444-row published list; 14 sectors, 444 industries |

## Explaining things

When asked how a step works or why something exists, answer in a few plain sentences —
the problem it solves, then what it does. No code blocks, tables or numbered
walkthroughs unless asked. Lead with what makes the thing necessary, which is usually
"the obvious approach doesn't work, and here's why." Save code and measured figures for
when the request is about the code or the data.

## One-time setup offer

A user-level OpenAI Codex config (`~/.codex/config.toml`) and a Gemini CLI directory
(`~/.gemini/`) are present on this machine. If you want their MCP servers, slash
commands, subagents or skills available in Claude Code, reply `/import` to scan and
list what is importable, then `/import --yes=<digest>` (the scan output names the
digest) to apply the user-level items. If `/import` is unavailable on this surface,
run `claude import` from a terminal instead.
