# SEC EDGAR Financial Lakehouse (2025–2026) — Guided PySpark DE Project

A resume-grade **Medallion Architecture (Bronze $\rightarrow$ Silver $\rightarrow$ Gold)** Data Engineering project built with PySpark over **all 7 available quarters of 2025–2026 U.S. SEC EDGAR Financial Statement Data Sets (`2025q1`–`2026q3`, ~25.8M numeric line items)** and SEC company ticker metadata (`company_tickers.json`).

---

  
### i. Requirements

Python 3.12 · OpenJDK 17 · `curl` · `unzip` · ~10 GB free disk · 8 GB RAM

The raw TSV alone is ~5 GB, and `data/raw/` holds ~5.6 GB once you keep the zips
alongside it; Bronze/Silver/Gold Parquet adds roughly the same again.

Resolved versions from the run these numbers came from:

| Package | Version |
|---|---|
| pyspark | 3.5.9 |
| pandas | 3.1.1 |
| numpy | 2.5.5 |
| pyarrow | 26.0.1 |
| jupyterlab | 4.6.6 |
| ipykernel | 7.4.0 |
| matplotlib | 3.11.2 |
| seaborn | 0.13.2 |
| bokeh | 3.10.2 |
| findspark | 2.0.1 |
| setuptools | 84.2.1 |
| handyspark | 0.2.2a1 |
| pyspark-dist-explore | 0.1.8 |

```bash
uv venv && uv pip install -r requirements.txt
```

### ii. Project Directory

```
sec-edgar-lakehouse/
├── requirements.txt
├── datasets_dl.sh                     # §2
├── sec_edgar_project_plan.md
├── _pyspark_sec.ipynb              # or 01_bronze.py … 04_benchmarks.py
├── .venv/
└── data/
    ├── raw/                           # datasets_dl.sh
    │   ├── 2025q1/ … 2026q3/          #   sub.txt, num.txt, tag.txt, pre.txt
    │   ├── fx/                        #   DEXJPUS.json, DEXCHUS.json, …
    │   ├── company_tickers_raw.json
    │   └── company_tickers_lines.json
    ├── bronze/                        # Milestone 1
    │   ├── num.parquet/
    │   ├── sub.parquet/
    │   ├── tag.parquet/
    │   └── fx_rates.parquet/          #   Milestone 2 (TODO 2.6)
    ├── quarantine/                    # Milestone 1
    │   └── num_rejected.parquet/
    ├── silver/                        # Milestone 2
    │   ├── filings_clean.parquet/
    │   └── financial_facts.parquet/
    └── gold/                          # Milestone 3
        ├── dim_company.parquet/
        ├── dim_metric_tag.parquet/
        └── fact_fundamentals.parquet/
```

---

## 1. Architecture & Data Flow

```mermaid
flowchart LR
    subgraph Raw["Raw Landing Zone (TSV & JSON)"]
        Z["2025q1..2026q3\n(sub, num, tag, pre .txt)"]
        T["company_tickers_lines.json"]
    end

    subgraph Bronze["Milestone 1: Bronze Layer (Parquet + Quarantine)"]
        B_SUB["bronze/sub.parquet"]
        B_NUM["bronze/num.parquet"]
        B_TAG["bronze/tag.parquet"]
        B_Q["quarantine/num_rejected.parquet"]
    end

    subgraph Silver["Milestone 2: Silver Layer (Cleaned & Enriched)"]
        S_FIL["silver/filings_clean.parquet\n(10-K/10-Q/20-F latest-per-period, Struct address,\nMap metadata, Broadcast ticker join)"]
        S_FACTS["silver/financial_facts.parquet\n(FX-normalized to USD, Array taxonomy split,\naccounting_std, value_raw provenance)"]
    end

    subgraph Gold["Milestone 3: Gold Layer (Kimball Star Schema)"]
        D_COMP["gold/dim_company.parquet\n(Monotonic Surrogate ID, CIK, Ticker, Sector)"]
        D_TAG["gold/dim_metric_tag.parquet"]
        F_FIN["gold/fact_fundamentals.parquet"]
    end

    Z -->|TODO 1: StructType &\nWildcard Read| Bronze
    T -->|JSON Read| Silver
    B_SUB & B_NUM & B_TAG -->|TODO 2: F.when, F.split, struct,\ncreate_map, broadcast, Window| Silver
    S_FIL & S_FACTS -->|TODO 3: Surrogate Keys,\nWindow Ranking & Spark SQL| Gold
```

---

## 2. Step 0: Data Procurement Script (`datasets_dl.sh`)

All SEC endpoints return `HTTP/2 200 OK` without an API key as long as you pass a descriptive `User-Agent` header (`AppName ContactEmail`).

Create a folder `sec-edgar-lakehouse/`, save the script below as `sec-edgar-lakehouse/datasets_dl.sh`, and run `bash datasets_dl.sh`:

```bash
#!/usr/bin/env bash
# -e exit on any error | -u error on undefined variable | -o pipefail fail if ANY
# pipeline stage fails, not just the last. Without this a failed curl passes silently.
set -euo pipefail

mkdir -p data/raw   # -p: create parents, and don't error if it already exists

# SEC requires a custom User-Agent header in the format: "Sample Company Name AdminContact@<sample company domain>.com"
USER_AGENT="PySparkDataLakehouseProject developer@example.com"   # no spaces around =
BASE_URL="https://www.sec.gov/files/dera/data/financial-statement-data-sets"

# An array. "${QUARTERS[@]}" below expands to every element as a separate word.
QUARTERS=("2025q1" "2025q2" "2025q3" "2025q4" "2026q1" "2026q2" "2026q3")

echo "=== 1. Downloading SEC quarterly XBRL bundles (2025q1 - 2026q3) ==="
for q in "${QUARTERS[@]}"; do          # each pass sets q to one quarter string
    zip_path="data/raw/${q}.zip"
    extract_dir="data/raw/${q}"

    # The idempotency guard is the EXTRACTED directory, not the zip: the zip is
    # deleted after a successful extract (see below), so testing for it would
    # re-download all 583 MB on every run.
    # [ ... ] is a test: -f "is a regular file", -d "is a directory", ! negates it.
    if [ ! -d "$extract_dir" ]; then
        if [ ! -f "$zip_path" ]; then
            echo "Downloading ${q}.zip ..."
            # -f fail on HTTP errors (don't save an error page) | -L follow redirects
            # -H add a header | -o write to this file
            curl -fL -H "User-Agent: ${USER_AGENT}" -o "$zip_path" "${BASE_URL}/${q}.zip"
        fi
        echo "Extracting ${q}.zip -> ${extract_dir}/ ..."
        mkdir -p "$extract_dir"
        unzip -q "$zip_path" -d "$extract_dir"   # -q quiet | -d into this dir

        # Drop the archive once the extract succeeded. `set -e` already aborts on a
        # bad unzip, but test the payload explicitly: a truncated download can still
        # unzip to a partial tree, and deleting the zip then loses the only copy.
        # num.txt is the big one, so if it is present the extract really finished.
        if [ -s "${extract_dir}/num.txt" ] && [ -s "${extract_dir}/sub.txt" ]; then
            rm -f "$zip_path"          # -f: no error if already gone
        else
            echo "WARNING: ${q} extract looks incomplete — keeping ${zip_path}" >&2
        fi
    fi
done

# Reclaims ~583 MB. Worth keeping in perspective: the extracted TSV is ~4.7 GB, so
# this is roughly 11% of the footprint, not a fix for being short on disk. The real
# reason to delete is that a stale zip and an extracted tree can silently disagree
# after SEC revises a quarter.
#
# To re-fetch one quarter from scratch: rm -rf data/raw/2025q1 && bash datasets_dl.sh
# Note every variable is wrapped in "..." — unquoted, a path containing a space
# would be split into two arguments. Quoting here is a bug you avoid, not a style.

echo "=== 2. Downloading & normalizing company_tickers.json ==="
TICKERS_RAW="data/raw/company_tickers_raw.json"
TICKERS_LINES="data/raw/company_tickers_lines.json"

if [ ! -f "$TICKERS_RAW" ]; then
    curl -fL -H "User-Agent: ${USER_AGENT}" -o "$TICKERS_RAW" "https://www.sec.gov/files/company_tickers.json"
fi

# Convert SEC's {"0": {"cik_str": 320193, "ticker": "AAPL", "title": "Apple Inc."}, ...}
# into newline-delimited JSON records so spark.read.json() can read it directly.
# python3 -c runs inline Python from a string instead of from a file:
python3 -c '
import json
with open("data/raw/company_tickers_raw.json", "r", encoding="utf-8") as f:
    data = json.load(f)
with open("data/raw/company_tickers_lines.json", "w", encoding="utf-8") as out:
    for row in data.values():
        out.write(json.dumps(row) + "\n")
print(f"Wrote {len(data)} company ticker records to data/raw/company_tickers_lines.json")
'

echo "=== 3. Downloading FRED daily FX series ==="
# Milestone 2 (TODO 2.6) converts non-USD filings to USD. FRED needs a free API key
# from https://fredaccount.stlouisfed.org/apikeys — keep it in the ENVIRONMENT, never
# in this script, which is the file you would commit.
#   export FRED_API_KEY=...
FRED_KEY="${FRED_API_KEY:?set FRED_API_KEY before running (free key from FRED)}"
mkdir -p data/raw/fx

# 17 series quoted as foreign-per-USD, plus 4 quoted USD-per-unit (EUR/GBP/AUD/NZD),
# which TODO 2.6a inverts at load. Together they cover ~93.7% of the non-USD facts.
FX_SERIES=(DEXJPUS DEXCHUS DEXCAUS DEXBZUS DEXSIUS DEXHKUS DEXMXUS DEXKOUS \
           DEXMAUS DEXSZUS DEXTAUS DEXINUS DEXTHUS DEXSDUS DEXNOUS DEXDNUS \
           DEXSFUS DEXUSEU DEXUSUK DEXUSAL DEXUSNZ)

for sid in "${FX_SERIES[@]}"; do
    out="data/raw/fx/${sid}.json"
    if [ ! -f "$out" ]; then
        echo "Downloading ${sid} ..."
        # observation_start covers the earliest ddate a 2025q1 filing can report
        # (10-Ks restate two prior years) plus a 12-month lookback, because TODO 2.6
        # averages the trailing 4 quarters for annual figures.
        curl -fL -o "$out" "https://api.stlouisfed.org/fred/series/observations?series_id=${sid}&api_key=${FRED_KEY}&file_type=json&observation_start=2020-01-01"
    fi
done

echo "=== Done! Raw data ready in data/raw/ ==="
```

> **Disk & memory:** the 7 zips total ~611 MB and expand to roughly 5 GB of TSV. Extract to real disk, not a `tmpfs` mount like `/tmp`, which consumes RAM.

---

## 3. SEC EDGAR Raw File Reference

Each `data/raw/202*q*/` directory contains four tab-delimited (`.txt`) files. They form a
small relational schema: one filing header table, one tag dictionary, and two tables hanging
off both of them — `num.txt` holding the *values* and `pre.txt` holding the *presentation*.

```mermaid
flowchart TB
    SUB["<b>sub.txt</b> — Submissions\n<i>one row = one filing</i>\n\nPK: adsh\n7,009 rows / 36 cols\ncik, name, sic, form, fy, fp, period"]
    TAG["<b>tag.txt</b> — Taxonomy Tags\n<i>one row = one XBRL tag definition</i>\n\nPK: (tag, version)\n89,426 rows / 9 cols\ncustom, abstract, datatype, iord, crdr, tlabel"]
    NUM["<b>num.txt</b> — Numbers\n<i>one row = one reported value</i>\n\nPK: (adsh, tag, version, ddate,\nqtrs, uom, segments, coreg)\n3,409,930 rows / 10 cols\n<b>value</b>, footnote"]
    PRE["<b>pre.txt</b> — Presentation\n<i>one row = one statement line</i>\n\nPK: (adsh, report, line)\n769,822 rows / 10 cols\nstmt, plabel, negating, inpth, rfile"]

    SUB -->|"FK: adsh\n1 : many (avg 487 facts)"| NUM
    SUB -->|"FK: adsh\n1 : many (avg 110 lines)"| PRE
    TAG -->|"FK: (tag, version)\n1 : many"| NUM
    TAG -->|"FK: (tag, version)\n1 : many"| PRE
    NUM <-->|"(adsh, tag, version)\nkey sets IDENTICAL — 692,225 each,\nzero orphans either way.\nJoin inflates up to 5x: one tag can\nsit on 5 statements."| PRE

    classDef hub fill:#1f3b57,stroke:#4a90c2,stroke-width:2px,color:#fff
    classDef fact fill:#1f4f3a,stroke:#4caf82,stroke-width:2px,color:#fff
    classDef unused fill:#4a3b1f,stroke:#c2a04a,stroke-width:2px,color:#fff,stroke-dasharray:4 3
    class SUB,TAG hub
    class NUM fact
    class PRE unused
```

Every foreign key above was checked against 2025q2 and holds with **zero orphans in either
direction**: all 7,009 `adsh` values in `num.txt` and `pre.txt` exist in `sub.txt`, every
`sub.adsh` has at least one row in both, and all 89,426 `(tag, version)` pairs used by
`num.txt` and `pre.txt` exist in `tag.txt`. So the archive is internally consistent — you do
not need orphan-rejection logic for these joins, only the null-`value` quarantine of Milestone 1.

> **One caveat on `num.txt`'s primary key.** SEC documents the 8-column composite above as the
> grain, but it is *not* quite unique in practice: 2025q2 has **39 duplicate keys**, all from a
> single filing (`0001918712-25-000030`), and 38 of the 39 pairs carry *different* `value`s.
> The cause is visible in the data — that filer emitted a dimension member with an empty value
> (`OpenForwardForeignCurrencyContractIdentifier=, Canadian Imperial Bank of Commerce 4;`), so
> genuinely distinct derivative contracts collapse onto one `segments` string. It is a filer-side
> tagging defect, not a parsing artifact. Harmless here (Milestone 2 filters to null `segments`),
> but do not assert that key as unique without a `dropDuplicates`.

### A. `sub.txt` (Submissions — 36 columns)
| ColumnPosition | Column Name | Type | Description |
|---|---|---|---|
| 0 | `adsh` | `StringType` | 20-char Accession Number (Primary Key of a filing, e.g. `0000320193-25-000010`) |
| 1 | `cik` | `IntegerType` | 10-digit Central Index Key identifying the company |
| 2 | `name` | `StringType` | Registrant company name |
| 3 | `sic` | `IntegerType` | 4-digit Standard Industrial Classification code |
| 4–8 | `countryba`, `stprba`, `cityba`, `zipba`, `bas1` | `StringType` | Business address fields (Country, State, City, Zip, Street 1) |
| 9–11 | `bas2`, `baph`, `countryma` | `StringType` | Business Street 2, Business Phone, Mailing Country |
| 12–15 | `stprma`, `cityma`, `zipma`, `mas1` | `StringType` | Mailing State, City, Zip, Street 1 |
| 16–20 | `mas2`, `countryinc`, `stprinc`, `ein`, `former` | `StringType` | Mailing Street 2, Country/State of Incorporation, EIN, Former Name |
| 21–24 | `changed`, `afs`, `wksi`, `fye` | `StringType` | Date name changed, Filer status (`1-LAF`, etc.), WKSI flag, Fiscal Year End (`MMDD`) |
| 25 | `form` | `StringType` | Submission form type (`10-K`, `10-Q`, `8-K`, `10-K/A`, etc.) |
| 26 | `period` | `StringType` | Balance Sheet date (`YYYYMMDD`) |
| 27 | `fy` | `IntegerType` | Fiscal Year (`2024`, `2025`, `2026`) |
| 28 | `fp` | `StringType` | Fiscal Period Focus (`FY`, `Q1`, `Q2`, `Q3`, `Q4`) |
| 29 | `filed` | `StringType` | SEC filing date (`YYYYMMDD`) |
| 30 | `accepted` | `StringType` | Acceptance timestamp |
| 31–35 | `prevrpt`, `detail`, `instance`, `nciks`, `aciks` | `StringType` | Flags & instance document metadata |

### B. `num.txt` (Numbers / Financial Facts — 10 columns in 2025–2026)
> **Note:** Check line 1 of `data/raw/2025q1/num.txt` (`head -n 1 data/raw/2025q1/num.txt`) to verify the exact column order on disk before defining `numSchema`.

| Column Name | Type | Description |
|---|---|---|
| `adsh` | `StringType` | 20-char Accession Number (Foreign Key $\rightarrow$ `sub.adsh`) |
| `tag` | `StringType` | XBRL metric tag (e.g. `Revenues`, `NetIncomeLoss`, `Assets`, `Liabilities`) |
| `version` | `StringType` | Taxonomy version (`us-gaap/2025`, `ifrs-full/2024`, or `adsh` if custom) |
| `ddate` | `StringType` | Period end date (`YYYYMMDD`) |
| `qtrs` | `IntegerType` | Duration in quarters (`0` = point-in-time Balance Sheet, `1` = 3-month QTR, `4` = 12-month FY) |
| `uom` | `StringType` | Unit of measure (`USD`, `shares`, `pure`, `USD/shares`) |
| `segments` | `StringType` | Disaggregated XBRL dimensional segment string (nullable) |
| `coreg` | `StringType` | Co-registrant name (nullable) |
| `value` | `DoubleType` | Reported numeric amount (nullable) |
| `footnote` | `StringType` | Footnote text (nullable) |

### C. `tag.txt` (Taxonomy Tags — 9 columns)
| Column Name | Type | Description |
|---|---|---|
| `tag` | `StringType` | Tag identifier (`Revenues`, `Assets`, etc.) |
| `version` | `StringType` | Taxonomy version (`us-gaap/2025`, etc.) |
| `custom` | `IntegerType` | `0` = Standard taxonomy tag, `1` = Custom filer extension tag |
| `abstract` | `IntegerType` | `1` if header/abstract, `0` if numeric fact |
| `datatype` | `StringType` | `monetary`, `shares`, `perShare`, `percent`, etc. |
| `iord` | `StringType` | `I` = Instant (point-in-time), `D` = Duration (period) |
| `crdr` | `StringType` | `C` = Credit, `D` = Debit |
| `tlabel` | `StringType` | Human-readable tag label |
| `doc` | `StringType` | Detailed accounting definition |

### D. `pre.txt` (Presentation of Statements — 10 columns)
One row per **line of a rendered financial statement**, not per fact. The same tag can appear on more than one statement (`NetIncomeLoss` on both the Income Statement and the Cash Flow; `Cash` on both the Balance Sheet and the Cash Flow), so `pre.txt` carries *more rows* than it has distinct `(adsh, tag, version)` keys — 769,822 rows over 692,225 keys in `2025q2`. On that triple its key set is **exactly equal** to `num.txt`'s (692,225 keys, zero orphans either way), but the *grain differs*: `num` multiplies along period/dimension (mean 4.93 rows per key, median 2, max 3,949), `pre` along statement location (mean 1.11, median 1, max 24). A naive join is therefore a partial cartesian product — 4,722,958 rows against `num`'s 3,409,930, a 1.39× inflation of duplicated values — so pick one `stmt` per fact before joining. This project never reads it — see §4.A.

| ColumnPosition | Column Name | Type | Description |
|---|---|---|---|
| 0 | `adsh` | `StringType` | 20-char Accession Number (Foreign Key $\rightarrow$ `sub.adsh`) |
| 1 | `report` | `IntegerType` | Report grouping — the "R file" number as posted on EDGAR (`2`–`258` in 2025q2) |
| 2 | `line` | `IntegerType` | The tag's presentation line order within that report (`1`–`470` in 2025q2) |
| 3 | `stmt` | `StringType` | Statement location: `BS` Balance Sheet, `IS` Income Statement, `CF` Cash Flow, `EQ` Equity, `CI` Comprehensive Income, `SI` Schedule of Investments, `UN` Unclassifiable |
| 4 | `inpth` | `IntegerType` | `1` if the value was presented *parenthetically* rather than in its own column (e.g. "Receivables (net of allowance of $200)"), else `0` |
| 5 | `rfile` | `StringType` | Rendered file type: `H` = `.htm`, `X` = `.xml` (every 2025q2 row is `H`) |
| 6 | `tag` | `StringType` | The tag the filer chose for this line item (Foreign Key $\rightarrow$ `tag.tag`) |
| 7 | `version` | `StringType` | Taxonomy version if standard, otherwise `adsh` (Foreign Key $\rightarrow$ `tag.version`) |
| 8 | `plabel` | `StringType` | The *preferred label* — the human text actually printed on the statement line (e.g. `Net revenue`, `Total cost of sales`) |
| 9 | `negating` | `IntegerType` | `1` if `plabel` is a negating label (value displayed with flipped sign), else `0` |

> **Grain:** `(adsh, report, line)` — the three `Key` columns in SEC's own Figure 5. `stmt`
> and `plabel` are the only columns that are ever null, and only in a handful of rows
> (29 and 58 respectively out of 769,822 in 2025q2).

### E. `readme.htm` (SEC's Field Dictionary)
Not a data file — a ~150 KB HTML copy of SEC's *Financial Statement Data Sets* documentation, shipped in every quarterly archive. It is the authoritative source for the four tables above, including each field's max size, nullability and key role. 

| Section | Contents |
|---|---|
| 1. Overview | What the data sets are: selected numeric data extracted from XBRL financial statements, "as filed" by the registrant, refreshed quarterly |
| 2. Scope | What is in scope: numeric data from the primary statements (Balance Sheet, Income Statement, Cash Flows, Changes in Equity, Comprehensive Income) plus their page footnotes, from rendered XBRL submissions (`10-K`, `10-Q`, `20-F`, `40-F`), 4/15/2009 onward, all "as filed" |
| 3. Organization | Figure 1 — the data relationships (how `SUB`, `TAG`, `NUM` and `PRE` join) |
| 4. File Formats | One encoding for all four data sets: UTF-8, tab-delimited, `\n`-terminated, first line the column names in **lowercase** — why `sep="\t"` plus an explicit schema is the correct read |
| 5.1 SUB | Figure 2 — the 36 `sub.txt` fields (the only figure with a `Source` column: `EDGAR` = from the submission header, `XBRL` = from the filer's XBRL) |
| 5.2 TAG | Figure 3 — the 9 `tag.txt` fields |
| 5.3 NUM | Figure 4 — the 10 `num.txt` fields |
| 5.4 PRE | Figure 5 — the 10 `pre.txt` fields |

> Each Figure is a table of **Field Name / Field Description / Field Type (format) / Max Size /
> May be NULL / Key**. The `Key` column is where the composite grains in TODO 0.3 and §4.D come
> from, and the `May be NULL` column tells you which quarantine checks in Milestone 1 are
> actually possible. Read §5 once against `head -n 1` of each `.txt` file before writing schemas.

---

## 4. Step 0.5: Reconnaissance — Read the Data Before You Write Spark

Everything in these archives is plain TSV. Standard shell tools answer every structural question below in seconds, and you should be able to answer all of them *before* a `SparkSession` ever starts. Record your answers in the table in §4.D — the later milestones assume you have them.

### A. What the archive actually contains

```bash
unzip -l data/raw/2025q1.zip   # -l lists archive contents WITHOUT extracting
ls -la data/raw/2025q1/        # -l long format (size, date) | -a include hidden
```

| File | Size | Grain — one row is… | Used in this project? |
|---|---|---|---|
| `sub.txt` | `_1833 KB_` | one `_filing per company_` | yes — Bronze + Silver |
| `num.txt` | `_517768 KB_` | one `_financial data point for a company_` | yes — the fact source |
| `tag.txt` | `_18930 KB_` | one `_data point details and explanation_` | yes — `dim_metric_tag` |
| `pre.txt` | `_90509 KB_` | `_one line in a rendered SEC statement_` | no — never read |
| `readme.htm` | ~150 KB | SEC's own field dictionary | skim it once |

`pre.txt` is the *presentation linkbase*: it records which statement a tag belongs to (income statement vs. balance sheet vs. cash flow) and the order in which it is displayed. This project never reads it — roughly 90 MB per quarter of structure left on the table. Worth asking yourself what you could build with it that you currently cannot.

### B. Establish the grain

The first question to ask of any table is what makes one row unique.

```bash
# TODO 0.1: data rows per file (mind the header line)
# wc -l counts lines. * is a glob: the shell expands it to every matching
# filename before wc runs. Each count INCLUDES the header row.
wc -l data/raw/2025q1/*.txt

# TODO 0.2: is `adsh` unique in sub.txt? Compare these two numbers.
# The awk idiom every command below is a variation on:
#   -F'\t'      split each line on TABS into fields $1, $2, $3 ... (these are TSV)
#   NR          current row number, so NR>1 SKIPS THE HEADER line
#   {print $1}  print field 1 — in sub.txt that is `adsh`
#   |           a pipe: send this command's output as the next command's input
awk -F'\t' 'NR>1{print $1}' data/raw/2025q1/sub.txt | wc -l
# sort -u sorts AND drops duplicates -> a count of DISTINCT values. If this
# matches the number above, `adsh` is unique and is sub.txt's primary key.
# (Want to SEE the dupes instead of count them? `| sort | uniq -d` — uniq only
#  compares adjacent lines, which is why it needs sorted input.)
awk -F'\t' 'NR>1{print $1}' data/raw/2025q1/sub.txt | sort -u | wc -l

# TODO 0.3: `adsh` is NOT unique in num.txt. How many numeric facts does one
# filing contribute on average? (rows in num ÷ distinct adsh in num)
# NF = number of fields on the line, so the NR==1 block scans the header to FIND
# which column is named `adsh` instead of hardcoding $1 — then `next` skips to the
# following line so the header is never counted. t++ counts data rows; s[$c] just
# creates a key per distinct adsh (no value needed), and length(s) counts those keys.
awk -F'\t' 'NR==1{for(i=1;i<=NF;i++)if($i=="adsh")c=i;next}{t++;s[$c]}END{print t/length(s)}' data/raw/2025q1/num.txt
# 2025q1: 587.2 numeric FACTS per filing (2025q2 is 486.5 — it varies by quarter,
# since Q1 carries the 10-K annual filings). Facts, not line items: one fact is one
# value for one tag over one period, so a single tag contributes several rows
# (different ddate/qtrs). Statement LINE ITEMS are pre.txt's grain, ~110 per filing.
```

Now finish this sentence in your own words. It is the single most useful thing to know about this dataset:

> One row of `num.txt` is one `_financial fact_` reported for one `_company_` measured over one `_quarter_`.

### C. Six properties that shape every filter you will write

```bash
# TODO 0.4: unit of measure — what fraction is USD, and what else shows up?
# Frequency count: c[$6]++ is an associative array — for each row, increment the
# bucket named by field 6's value. 
# END{...} runs once after all input is read.
# sort -rn = -n numeric, -r descending. 
# head = first 10 lines.
# Swap the field number to profile any column: $5 = qtrs, $26 in sub.txt = form.
awk -F'\t' 'NR>1{c[$6]++} END{for(k in c) print c[k], k}' data/raw/2025q1/num.txt | sort -rn | head
# 3050873 USD
# 234971 shares
# 202599 pure
# 44652 CAD
# 39787 EUR
# 24198 GBP
# 17693 CNY
# 10083 BRL
# 3912 COP
# 3500 Rate
#   Q: Milestone 2 filters `uom` to a 3-letter currency code. What breaks if you
#      skip that filter entirely?
#  Non-currency units get in: `shares`, `pure`, `USD/shares` — and, check for
#  yourself, `BTC`/`XRP`/`ETC`. None of those can be summed as money or sent
#  through an FX conversion. Note the filter is NOT `uom == "USD"`: foreign
#  currencies are kept and converted in TODO 2.6, not discarded.

# TODO 0.5: qtrs — the duration of the measurement, in quarters.
awk -F'\t' 'NR>1{c[$5]++} END{for(k in c) print c[k], k}' data/raw/2025q1/num.txt | sort -rn | head
#   Q: §3 documents 0, 1 and 4. You will also find 2 and 3 in volume — what are they?
#   YTD (cumulative from FY start): 2 = 6mo (Q2 10-Q), 3 = 9mo (Q3 10-Q).
#   Q: which value do you need for an ANNUAL figure? For a balance-sheet total?
#   Annual: q4
#   Balance sheet: snapshot as of FY end so 0
#   Q: Why does the reporting include q > 4?
#   - include figures pre-ipo/filing
#   - contractual obiligations/long-term plan/multi-year contract
#   - transition period (changing FY-end)

# TODO 0.6: version — standard taxonomy vs. a filer's own extension tag.
# ~ is a regex match; /\// is a literal forward slash (backslash escapes it).
awk -F'\t' 'NR>1{if($3 ~ /\//) a++; else b++} END{print "with slash:", a, "without:", b}' data/raw/2025q1/num.txt
#   Q: pick a few rows with no slash. What is `version` equal to instead?
#   - adsh
#   Q: this is why TODO 2.5 splits on "/" and defaults to "custom".

# TODO 0.7: segments — null means a consolidated, company-level figure.
#   Write the awk yourself: count null vs non-null `segments`.
awk -F'\t' 'NR>1 { if ($7 == "") a++; else b++ } END { print "is null:", a+0, "not null:", b+0 }' data/raw/2025q1/num.txt
#   Q: a non-null row is a BREAKDOWN (revenue by region, by product line). What happens to your totals if you sum both
#   - double counting
 
# TODO 0.8: null in `value` col. How many rows, and what fraction?
# NF is last col
awk -F'\t' 'NR>1 { if ($(NF-1) == "") a++; else b++ } END { print "is null:", a+0, "not null:", b+0 }'  data/raw/2025q1/num.txt
#   Q: these become your quarantine rows in Milestone 1. Is a null value the only defect you would expect in this data, or just the only one that occurs?
#   - it's not a defect

# TODO 0.9: which form types exist, and how many of each?
awk -F'\t' 'NR>1{c[$26]++} END{for(k in c) print c[k], k}' data/raw/2025q1/sub.txt | sort -rn | head -12   # head -12: first 12 instead of 10
#   Q: Milestone 2 keeps "10-K", "10-Q" and "20-F". Find the AMENDED form types. Are they inside or outside that filter?
#   - Outside       

# TODO 0.10: the property that governs every aggregate you write in Milestone 3.
# Take any large company's 10-K accession number from sub.txt, then grep prints lines containing a pattern. 
# The trailing \ escapes the newline, continuing one command onto the next line.
# Note: no NR>1 here — the bare condition itself does the filtering. 
# Keeps rows where tag is Revenues and qtrs is 4 (annual), printing ddate and value.
grep "<paste adsh here>" data/raw/2025q1/num.txt \
  | awk -F'\t' '$2=="Revenues" && $5==4 {print $4, $9}' | sort
# Q: how many DIFFERENT ddate values come back?
#   Q: so does one 10-K report one year of revenue, or several?
#   Q: if you reduce that set with MAX(value), which year do you get for a company
#      whose revenue FELL? Carry this answer into Milestone 3.
```

### D. Fill this in before writing any Spark

| Question | Your answer |
|---|---|
| Rows in `num.txt`, one quarter | `______` |
| Rows in `sub.txt`, one quarter | `______` |
| Numeric facts per filing, average | `______` |
| Composite key of a `num.txt` row | `______` |
| % of rows where `uom == "USD"` | `______` |
| `qtrs` for an annual figure / for a balance-sheet item | `______` / `______` |
| % of rows with a custom (no-slash) `version` | `______` |
| % of rows with non-null `segments` | `______` |
| Distinct `ddate` values for one tag in one 10-K | `______` |
| Form types present; which three you keep; which you silently drop | `______` |

If you can fill that in without re-running anything, you understand the dataset well enough to start Milestone 1.

<details>
<summary>Reference answers (7-quarter totals) — check yourself against these once you have your own</summary>

| Question | Answer |
|---|---|
| Rows in `num.txt`, one quarter | 3.41M – 3.91M (25,826,602 across all 7) |
| Rows in `sub.txt`, one quarter | 6,169 – 7,714 (46,484 across all 7) |
| Numeric facts per filing, average | ~556 |
| Composite key of a `num.txt` row | `(adsh, tag, version, ddate, qtrs, uom, segments, coreg)` |
| % of rows where `uom == "USD"` | 81.9% |
| `qtrs` for an annual figure / for a balance-sheet item | `4` / `0` |
| % of rows with a custom (no-slash) `version` | 8.56% |
| % of rows with non-null `segments` | 58.7% |
| Distinct `ddate` values for one tag in one 10-K | usually 3 (current year + two comparatives), but ~38% of filings show only 2 — smaller reporting companies may give one comparative instead of two. Either way it is >1, which is the point |
| Form types present; which three you keep; which you silently drop | 10-Q 28,310 · 10-K 10,706 · 20-F 2,042 · 10-K/A 380 · 10-Q/A 346 · 40-F 272 · 20-F/A 117. Keep 10-K + 10-Q + 20-F = 41,058. Drop 1,917 amendments (incl. 117 `20-F/A`) and 3,509 others — of which 272 are `40-F`, the Canadian MJDS annual report, the one remaining annual form outside the filter |

Every `adsh` in `sub.txt` also appears in `num.txt`: 46,484 distinct accession numbers in both, so no filing is factless.

</details>

---

## 5. Guided Milestones & Hands-On `# TODO` Exercises

You can implement these milestones in a Jupyter notebook (`_pyspark_sec.ipynb`) or modular scripts (`01_bronze.py`, `02_silver.py`, `03_gold.py`, `04_benchmarks.py`). In a notebook the imports carry across cells; if you split into scripts, each file needs its own imports and its own copy of `num_schema`.

---

### Milestone 1: Explicit Schemas, Wildcard Ingestion & Dead-Letter Quarantine (Bronze Layer)

**Skills practiced:** `SparkSession`, `StructType`, `StructField`, wildcard file reads, `.filter()`, `.isNull()`, `.isNotNull()`, `F.length()`, `F.when().otherwise()`, `.write.parquet(..., mode="overwrite")`.

```python
from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, DoubleType, LongType
)

# TODO 1.1: Initialize a SparkSession named "sec-edgar-lakehouse" using local[*]
# The default 1 GB driver heap will not hold a cached 8.7M-row fact table in
# Milestone 4. Raise it here, once, rather than discovering it at Benchmark 3.
spark = (
    SparkSession.______
    .master("local[*]")
    .______("sec-edgar-lakehouse")
    .config("spark.driver.memory", "4g")
    .______()
)

# First, inspect the exact header line of num.txt and tag.txt from disk:
# !head -n 1 data/raw/2025q1/num.txt
# !head -n 1 data/raw/2025q1/tag.txt

# TODO 1.2: Define explicit StructType schemas for `num_schema` and `tag_schema`
# matching the exact column order printed by `head -n 1`.
num_schema = ______([
    ______("adsh", StringType(), True),
    ______("tag", StringType(), True),
    ______("version", StringType(), True),
    ______("ddate", StringType(), True),
    ______("qtrs", IntegerType(), True),
    ______("uom", StringType(), True),
    ______("segments", StringType(), True),
    ______("coreg", StringType(), True),
    ______("value", DoubleType(), True),
    ______("footnote", StringType(), True),
])

tag_schema = ______([
    ______("tag", StringType(), True),
    ______("version", StringType(), True),
    ______("custom", IntegerType(), True),
    ______("abstract", IntegerType(), True),
    ______("datatype", StringType(), True),
    ______("iord", StringType(), True),
    ______("crdr", StringType(), True),
    ______("tlabel", StringType(), True),
    ______("doc", StringType(), True),
])

# TODO 1.3: Read all 7 quarters of num.txt, tag.txt, and sub.txt at once using a wildcard path
# Hint: use sep="\t", header=True, and pass your explicit schema for num and tag.
num_raw_df = spark.read.csv("data/raw/202*q*/num.txt", sep="\t", header=True, schema=______)
tag_raw_df = spark.read.csv("data/raw/202*q*/tag.txt", sep="\t", header=True, schema=______)
sub_raw_df = spark.read.csv("data/raw/202*q*/sub.txt", sep="\t", header=True, inferSchema=True)

# Sanity check your read before going further: the row count must equal the raw
# line count minus one header line per quarter. If it does not, your separator,
# quoting or schema is wrong and every number downstream inherits the error.
#   wc -l data/raw/202*q*/num.txt     # 25,826,609 = 25,826,602 rows + 7 headers
print("num rows:", num_raw_df.count())

# That check passes here, but do not take it as proof the file is plain TSV. 78,127
# lines in 2026q3 alone contain a `"` character, and on 22 of them a quoted field
# holds an embedded tab — so a naive `awk -F'\t'` sees the wrong number of fields
# and silently shifts `value` into the wrong column. Spark's CSV reader handles the
# quoting correctly, which is the point: if you cross-check a Spark number with a
# shell one-liner and they disagree, suspect the one-liner first. (Row counts do
# agree, because no field contains an embedded NEWLINE — a different and much
# nastier case that would break `wc -l` too.)

# Note on `sub_raw_df`: inferSchema types the all-digit date columns — `period`,
# `filed`, `changed` — as integers. Check `sub_raw_df.dtypes` and keep it in mind:
# it is why TODO 2.3 has to cast `filed` back to a string before putting it in a map.

# TODO 1.4: Dead-Letter Quarantine Split on `num_raw_df`
# A valid numeric fact MUST have:
#   1. adsh is not null AND length(adsh) == 20
#   2. tag is not null
#   3. value is not null
#   4. ddate is not null AND length(ddate) == 8
#   5. qtrs is not null AND between 0 and 200
#
# On that last one: `qtrs` counts the quarters the measurement spans, so 0-4 covers
# the ordinary cases and the 5-128 range holds legitimate inception-to-date
# cumulative durations — do NOT quarantine those. But 2026q3 ships rows with
# qtrs = 7285 and 7288, i.e. eighteen centuries, which are plainly corrupt. 200
# quarters (50 years) is a generous ceiling that admits every real duration in the
# dataset and still traps those.
valid_condition = (
    num_raw_df.adsh.______() &
    (F.______(num_raw_df.adsh) == 20) &
    num_raw_df.tag.______() &
    num_raw_df.value.______() &
    num_raw_df.ddate.______() &
    (F.______(num_raw_df.ddate) == 8) &
    num_raw_df.qtrs.______() &
    num_raw_df.qtrs.______(0, 200)
)

# Keep valid rows in `num_bronze_df` and route rejected rows (~valid_condition) to `num_quarantine_df`
num_bronze_df = num_raw_df.______(valid_condition)
num_quarantine_df = (
    num_raw_df
    .______(______ valid_condition)
    .withColumn(
        "reject_reason",
        F.______(num_raw_df.adsh.isNull() | (F.length(num_raw_df.adsh) != 20), "INVALID_ADSH")
         .______(num_raw_df.value.isNull(), "NULL_NUMERIC_VALUE")
         .______(num_raw_df.ddate.isNull() | (F.length(num_raw_df.ddate) != 8), "INVALID_DDATE")
         .______(num_raw_df.qtrs.isNull() | ~num_raw_df.qtrs.between(0, 200), "IMPLAUSIBLE_QTRS")
         .______("OTHER_SCHEMA_VIOLATION")
    )
)

# TODO 1.5: Write Bronze tables and Quarantine table to Parquet (mode="overwrite")
num_bronze_df.write.______("data/bronze/num.parquet", mode="______")
num_quarantine_df.write.______("data/quarantine/num_rejected.parquet", mode="______")
sub_raw_df.write.______("data/bronze/sub.parquet", mode="______")
tag_raw_df.write.______("data/bronze/tag.parquet", mode="______")
```

**Self-Check Assertions (Milestone 1):**
```python
assert spark.read.parquet("data/bronze/num.parquet").filter(F.col("value").isNull()).count() == 0
print("Quarantine breakdown:")
spark.read.parquet("data/quarantine/num_rejected.parquet").groupBy("reject_reason").count().show()
```

> Two of the five `reject_reason` branches fire on this dataset. `NULL_NUMERIC_VALUE`
> dominates by volume (1,151,680 rows, 4.5% of the raw feed). `IMPLAUSIBLE_QTRS` catches
> exactly 2 — and both are dropped later anyway by the currency/consolidated predicate in
> TODO 2.5, so Bronze shrinks by 2 and Silver and Gold do not move at all. Catch them
> regardless: they are the direct answer to TODO 0.8. A null `value` is *not* the only
> defect that occurs here, only the obvious one, and the branch that finds the
> non-obvious defect is worth more than its row count. SEC's pipeline does
> enforce the `adsh` and `ddate` formats, so those two branches sit at zero across all
> 25.8M rows. Keep them anyway: they are what makes the pattern reusable against a feed
> you do not control, and the exercise is in chaining `when().otherwise()`, not in the
> hit rate.

---

### Milestone 2: Silver Layer — Deterministic Dedup, Complex Types (`Struct`, `Map`, `Array`) & Broadcast Join

**Skills practiced:** `.isin()`, `.between()`, `F.upper()`, `Window.partitionBy().orderBy()`, `F.row_number()`, `F.length()`, `F.struct()`, `F.create_map()`, `F.lit()`, `F.split()`, `.getItem()`, `F.size()`, `F.broadcast()`.

```python
from pyspark.sql import Window
from pyspark.sql.types import StringType, IntegerType
import pyspark.sql.functions as F

sub_bronze = spark.read.parquet("data/bronze/sub.parquet")
num_bronze = spark.read.parquet("data/bronze/num.parquet")
tickers_df = spark.read.json("data/raw/company_tickers_lines.json")

# TODO 2.1: Filter `sub_bronze` for primary corporate financial reports:
# Keep only rows where `form` is in ["10-K", "10-Q", "20-F"] and `cik` is not null.
# Standardize `name` to uppercase using F.upper().
#
# Why 20-F is in scope: it is the annual report of a FOREIGN PRIVATE ISSUER — the
# direct peer of a 10-K, filed by Sony, Alibaba, Elbit and 2,042 other filings here.
# Excluding it silently makes this warehouse "US domestic only" while no column says
# so. Two consequences you are accepting by including it:
#   - 20-F has NO quarterly counterpart (foreign issuers file 6-K, a free-form
#     furnishing with no stable grain), so this adds ANNUAL-only coverage for that
#     population. Any fp-based quarter-over-quarter query stays domestic-only.
#   - most 20-F filers report under IFRS, not US-GAAP, and many report in a
#     non-USD currency. TODO 2.5 and TODO 2.6 handle those; without them a 20-F
#     filing reaches Gold and then vanishes from every revenue query, which is
#     WORSE than clean exclusion because it looks like coverage.
# Still excluded: 6-K, 40-F (272 filings — Canadian MJDS annual; include it the same
# way if you want, the same IFRS/FX questions apply), S-1/F-1/F-4 registration
# statements (periods overlap later annual reports and would duplicate facts), and
# 8-K (event-driven, no periodic financials).
#
# Then reduce to one row per (cik, form, fy, fp). A company can file for the same
# period more than once; you want the one with the LATEST `filed` date, not an
# arbitrary one. `.dropDuplicates([...])` cannot express that — it keeps whichever
# row it happens to see first, and ordering the DataFrame beforehand does not
# influence it. Rank the rows inside each period with a Window instead and keep
# rank 1.
#
# Calibrate your expectations: this touches 110 of 40,947 groups (0.27%). It is a
# correctness guard, not a volume reducer — same-period refilings are rare here. The
# duplication that actually distorts your numbers is CROSS-filing, and Milestone 3
# deals with it.
#
# `filed` is a date, not a timestamp, so it ties: one dup group in this dataset has
# two rows filed the same day, and `row_number()` would break that tie arbitrarily.
# Order by `accepted` then `adsh` after it so the result is reproducible run to run.
# Note that the self-check below cannot catch this — it asserts one row per group,
# which an arbitrary pick also satisfies.
#
# Note what this step does NOT cover: amended filings carry form types "10-K/A",
# "10-Q/A" and "20-F/A", which the `.isin()` filter above has already discarded.
# Look at your TODO 0.9 counts and decide whether that is the behaviour you want.
w_filing = Window.______(["cik", "form", "fy", "fp"]).______(
    F.col("filed").______(), F.col("accepted").desc(), F.col("adsh")
)

filings_clean = (
    sub_bronze
    .filter(sub_bronze.form.______(["10-K", "10-Q", "20-F"]) & sub_bronze.cik.isNotNull())
    .withColumn("company_name", F.______(sub_bronze.name))
    .withColumn("_rn", F.______().over(w_filing))
    .filter(F.col("_rn") == ______)
    .drop("_rn")
)

# TODO 2.2: Classify `sic` (4-digit integer) into a human-readable `sector` column
# using chained F.when() and .between() / .otherwise().
#
# Order matters twice over. First, the narrow technology and pharma ranges must be
# tested BEFORE the wide 2000-3999 manufacturing range, or they are swallowed by it.
# Second: `sic` is null for some filings, and `.between()` on a null yields null,
# not False — so those rows fall all the way through to `.otherwise()` and get
# mislabelled. Catch null `sic` explicitly as the FIRST branch. This is not a corner
# case: 1,218 of the 41,058 filings you keep (3.0%) have no `sic`, and without the
# null branch every one of them is silently filed under "Other Services".
#   - sic is null -> "Unknown"
#   - sic between 3570 and 3579 OR between 3660 and 3699 OR between 7370 and 7379 -> "Technology"
#   - sic between 6000 and 6799 -> "Finance & Real Estate"
#   - sic between 2830 and 2836 OR between 3840 and 3851 OR between 8000 and 8099 -> "Healthcare & Pharma"
#   - sic between 1300 and 1389 OR between 2900 and 2999 OR between 4900 and 4999 -> "Energy & Utilities"
#   - sic between 5000 and 5999 -> "Retail & Wholesale Trade"
#   - sic between 2000 and 3999 -> "Manufacturing & Industrials"
#   - otherwise -> "Other Services"
filings_clean = filings_clean.withColumn(
    "sector",
    F.______(F.col("sic").______(), "Unknown")
    .______(
        F.col("sic").______(3570, 3579) | F.col("sic").______(3660, 3699) | F.col("sic").______(7370, 7379),
        "Technology"
    )
    .______(F.col("sic").between(6000, 6799), "Finance & Real Estate")
    .______(
        F.col("sic").between(2830, 2836) | F.col("sic").between(3840, 3851) | F.col("sic").between(8000, 8099),
        "Healthcare & Pharma"
    )
    .______(
        F.col("sic").between(1300, 1389) | F.col("sic").between(2900, 2999) | F.col("sic").between(4900, 4999),
        "Energy & Utilities"
    )
    .______(F.col("sic").between(5000, 5999), "Retail & Wholesale Trade")
    .______(F.col("sic").between(2000, 3999), "Manufacturing & Industrials")
    .______("Other Services")
)

# TODO 2.3: Pack address columns into a nested StructType column `business_address`
# and filing metadata into a MapType column `filing_meta`, then drop the old flat columns.
# A MapType has ONE value type for every entry. `inferSchema` typed `filed` as an
# integer while `form` and `fp` are strings, so the three do not share a type as they
# stand. Catalyst will not refuse this — it quietly widens the map to
# map<string,string> and your integer arrives as '20250515'. Cast it yourself anyway:
# an implicit coercion you did not write is one you cannot rely on surviving a
# refactor, and the explicit cast documents the map's value type at the call site.
filings_clean = (
    filings_clean
    .withColumn(
        "business_address",
        F.______(
            F.col("countryba").alias("country"),
            F.col("stprba").alias("state"),
            F.col("cityba").alias("city"),
            F.col("zipba").alias("zip")
        )
    )
    .withColumn(
        "filing_meta",
        F.______(
            F.______("form"), F.col("form"),
            F.______("fp"), F.col("fp"),
            F.______("filed"), F.col("filed").cast(StringType())
        )
    )
    .______("countryba", "stprba", "cityba", "zipba")
)

# TODO 2.4: Broadcast Join with `tickers_df`
# `tickers_df` has columns: `cik_str`, `ticker`, `title`.
#
# One CIK can map to many tickers — preferred share classes, multiple common
# classes, and ETF issuers that register dozens of products under one CIK. Check
# for yourself before you write the join:
#     tickers_df.groupBy("cik_str").count().filter("count > 1").count()
# So reducing to one row per CIK is a CHOICE, and `.dropDuplicates(["cik"])` makes
# it for you at random: run it twice and you can get "BRK-A" then "BRK-B".
# Choose deterministically instead. The shortest ticker, tie-broken
# alphabetically, is a decent proxy for the primary common stock.
#
# Rename `cik_str` to `cik`, cast to IntegerType, rank with a Window, keep rank 1,
# and left-join onto `filings_clean` using F.broadcast().
w_ticker = Window.______("cik").______(F.______("ticker"), F.col("ticker"))

tickers_lookup = (
    tickers_df
    .withColumn("cik", F.col("cik_str").______(IntegerType()))
    .withColumn("_rn", F.______().over(w_ticker))
    .filter(F.col("_rn") == ______)
    .select("cik", "ticker")
)

filings_silver = filings_clean.______(
    F.______(tickers_lookup),
    on="cik",
    how="left"
)

# TODO 2.5: Clean `num_bronze` Using ArrayType Operations
# 1. Keep CURRENCY rows (not just USD) and segments.isNull() — see the note below
# 2. Split `version` (e.g. "us-gaap/2025") on "/" into an ArrayType column `version_parts`
# 3. Extract `taxonomy` (index 0) and `taxonomy_year` (index 1) using .getItem()
# 4. Derive `accounting_std` — three buckets, used by TODO 3.6's tag precedence
# 5. Drop the intermediate `version_parts` column
#
# On the currency predicate. Do NOT filter to `uom == "USD"`: 20-F filers are in
# scope (TODO 2.1) and many report in another currency entirely. Measured over all 7
# quarters, the consolidated non-null facts are 9,292,605 USD + 420,988 in 38 other
# currencies + 611,922 non-currency. A USD-only filter would discard the 420,988,
# which includes every figure Sony reports — Sony has ZERO USD facts out of 913.
#
# But do not drop the predicate either: `uom` also holds `shares`, `pure`,
# `USD/shares` AND — check for yourself — `BTC`, `XRP`, `ETC`. A crypto unit is not a
# currency and must never reach an FX conversion. Filter to a 3-letter uppercase
# alphabetic code and let TODO 2.6 decide what converts.
#
# On `accounting_std`. `taxonomy` is the raw string, which for a custom extension tag
# is the filing's own adsh (TODO 0.6). Collapse it to US-GAAP / IFRS / CUSTOM. This is
# not cosmetic: it is the field TODO 3.6 ranks on to resolve tag collisions, and it is
# what tells a reader of the final leaderboard that two different measurement regimes
# are being listed side by side.
IS_CURRENCY = F.col("uom").rlike("^[A-Z]{3}$")   # excludes shares/pure/USD-per-share

facts_silver = (
    num_bronze
    .filter(IS_CURRENCY & F.col("segments").isNull())
    .withColumn("version_parts", F.______(F.col("version"), "/"))
    .withColumn("taxonomy", F.col("version_parts").______(0))
    .withColumn(
        "taxonomy_year",
        F.when(F.______(F.col("version_parts")) > 1, F.col("version_parts").______(1))
         .otherwise(F.lit("custom"))
    )
    .withColumn(
        "accounting_std",
        F.when(F.col("taxonomy") == "us-gaap", F.lit("US-GAAP"))
         .when(F.col("taxonomy").startswith("ifrs"), F.lit("IFRS"))
         .______(F.lit("CUSTOM"))
    )
    .______("version_parts")
)

# TODO 2.6: FX Normalization — put every fact on a USD footing WITHOUT destroying
# the as-filed number. Skills practiced: Window with `rangeBetween`, F.last with
# ignorenulls for a forward-fill, F.sequence + F.explode to densify a calendar.
#
# Three tiers. FX touches the MINIMUM number of rows:
#   Tier 1  the filer already supplied a USD row for that fact -> use it, no FX.
#           Measured: Alibaba files CNY *and* USD (its own translation at an implied
#           6.898 CNY/USD) and Elbit files USD natively. Audited numbers beat anything
#           you compute, so prefer them.
#   Tier 2  no USD row exists -> convert, into `value` with the original pushed to
#           `value_raw`. Measured: Sony has ZERO USD facts out of 913, all JPY.
#   Tier 3  no FX series for that currency -> leave the row untouched and non-USD.
#
# WHICH RATE. `qtrs` already tells you the fact's type, so key the rate off it:
#   qtrs == 0   a balance-sheet INSTANT -> period-end SPOT rate at `ddate`
#   qtrs >= 1   an income-statement FLOW earned across the period -> AVERAGE of the
#               daily rates over the trailing qtrs*3 months ending `ddate`
# That is IAS 21 / ASC 830. Using spot for a flow is wrong by several percent in a
# year when the currency moved. (Equity lines technically use HISTORICAL rates — the
# rate at each transaction — which this dataset cannot support; that gap is why real
# translation differences land in OCI. Out of scope, but know it exists.)
#
# GAP FILLING. FRED is business-daily. A fiscal year ending 2026-03-31 (a Saturday)
# has no observation, and an equi-join on `ddate` would silently DROP the fact — which
# looks identical to a company that does not exist. Carry the PRIOR business day's
# rate forward, never the next one: a forward-looking fill uses information that did
# not exist at the reporting date.
#
# QUOTE DIRECTION — the landmine. FRED names most series <foreign>US = foreign units
# per USD, but FOUR of the ones you need are quoted the other way. Normalize every
# series to FOREIGN-UNITS-PER-USD at load, so the conversion downstream stays a plain
# division. Get this backwards on JPY and you are off by ~20,000x.
#
#   per-USD (divide):  JPY DEXJPUS · CNY DEXCHUS · CAD DEXCAUS · BRL DEXBZUS
#                      SGD DEXSIUS · HKD DEXHKUS · MXN DEXMXUS · KRW DEXKOUS
#                      MYR DEXMAUS · CHF DEXSZUS · TWD DEXTAUS · INR DEXINUS
#                      THB DEXTHUS · SEK DEXSDUS · NOK DEXNOUS · DKK DEXDNUS
#                      ZAR DEXSFUS
#   USD-per-unit (INVERT at load):  EUR DEXUSEU · GBP DEXUSUK · AUD DEXUSAL · NZD DEXUSNZ
#
# COVERAGE, measured over all 7 quarters on consolidated non-null facts:
#   9,292,605 USD · 420,988 in 38 other currencies · 611,922 non-currency.
#   The series above cover ~93.7% of those 420,988. The rest — ARS, ILS, PHP, IDR,
#   TRY, VND, CLP, COP, PEN, AED, KZT, BDT, AFN, GIP — have NO daily FRED series and
#   stay tier 3. Do not substitute a near-miss series: there is no ARS series, and
#   DEXVZUS is the Venezuelan bolivar, not the Argentine peso.
#   Also note `uom` contains BTC, XRP and ETC. A crypto unit is NOT a currency; the
#   IS_CURRENCY regex in TODO 2.5 lets them through, so tier 3 must swallow them.

# TODO 2.6a: load the FRED payloads and normalize every series to foreign-per-USD.
#
# FRED returns {"observations":[{"date":"...","value":"..."}]} per series, so read the
# directory with a schema and recover `series_id` from the filename — the payload does
# not repeat it. `F.input_file_name()` plus `F.regexp_extract` is the idiom:
fx_raw = (
    spark.read.option("multiLine", True).json("data/raw/fx/*.json")
    .withColumn("obs", F.explode("observations"))
    .withColumn("series_id",
                F.regexp_extract(F.input_file_name(), r"([A-Z]+)\.json$", 1))
    .select("series_id",
            F.col("obs.date").cast("date").alias("date"),
            F.col("obs.value").alias("value"))
)

# Map series -> ISO currency. Build it as a Spark map literal so the join stays a
# single pass with no Python-side lookup.
SERIES = {
    "DEXJPUS": "JPY", "DEXCHUS": "CNY", "DEXCAUS": "CAD", "DEXBZUS": "BRL",
    "DEXSIUS": "SGD", "DEXHKUS": "HKD", "DEXMXUS": "MXN", "DEXKOUS": "KRW",
    "DEXMAUS": "MYR", "DEXSZUS": "CHF", "DEXTAUS": "TWD", "DEXINUS": "INR",
    "DEXTHUS": "THB", "DEXSDUS": "SEK", "DEXNOUS": "NOK", "DEXDNUS": "DKK",
    "DEXSFUS": "ZAR",
    # quoted USD-per-unit — inverted below
    "DEXUSEU": "EUR", "DEXUSUK": "GBP", "DEXUSAL": "AUD", "DEXUSNZ": "NZD",
}
series_map = F.create_map(*[x for k, v in SERIES.items() for x in (F.lit(k), F.lit(v))])

INVERTED = ["DEXUSEU", "DEXUSUK", "DEXUSAL", "DEXUSNZ"]   # published as USD per unit

fx_daily = (
    fx_raw                                      # series_id, date, value
    .filter(F.col("value") != ______)           # FRED's non-trading-day marker
    .withColumn("rate", F.col("value").cast(______))
    .withColumn("currency", F.element_at(series_map, F.col("series_id")))
    .withColumn(
        "rate_per_usd",
        F.when(F.col("series_id").______(INVERTED), F.lit(1.0) / F.col("rate"))
         .otherwise(F.col("rate"))
    )
    .select("currency", F.col("date").alias("fx_date"), "rate_per_usd")
)

# TODO 2.6b: densify to every calendar day, carrying the prior observation forward.
# F.sequence + F.explode build the dense calendar; the Window does the fill.
calendar = (
    fx_daily.groupBy("currency")
    .agg(F.min("fx_date").alias("d0"), F.max("fx_date").alias("d1"))
    .withColumn("fx_date", F.______(F.______("d0", "d1", F.expr("INTERVAL 1 DAY"))))
    .select("currency", "fx_date")
)

w_ffill = (
    Window.partitionBy("currency").orderBy("fx_date")
          .rowsBetween(Window.______, 0)        # everything up to and including today
)

fx_dense = (
    calendar
    .join(fx_daily, ["currency", "fx_date"], "left")
    # F.last(..., ignorenulls=True) over an unbounded-preceding window IS
    # "most recent observation at or before this date". No lookahead is possible,
    # because the frame never sees a future row.
    .withColumn("spot", F.______("rate_per_usd", ignorenulls=______).over(w_ffill))
)

# TODO 2.6c: build the rate table at (uom, ddate, qtrs) grain — the grain is what
# ENFORCES spot-for-instants and average-for-flows.
spot_rates = fx_dense.select(
    F.col("currency").alias("uom"), F.col("fx_date").alias("ddate"),
    F.lit(0).alias("qtrs"), F.col("spot").alias("rate")
)

avg_rates = None
for q in [1, 2, 3, 4]:
    # rangeBetween needs a NUMERIC ordering column, hence the cast to long (seconds).
    w_avg = (
        Window.partitionBy("currency").orderBy(F.col("fx_date").cast("long"))
              .rangeBetween(-(q * 91 - 1) * 86400, 0)
    )
    part = (
        fx_dense
        # average the DENSE series, not just traded days: otherwise the mean tilts
        # toward whichever days happened to trade.
        .withColumn("rate", F.______("spot").over(w_avg))
        .select(F.col("currency").alias("uom"), F.col("fx_date").alias("ddate"),
                F.lit(q).alias("qtrs"), "rate")
    )
    avg_rates = part if avg_rates is None else avg_rates.unionByName(part)

# Only qtrs 1-4 get averages. The inception-to-date tail (5-128, TODO 0.5) would need
# multi-year windows, and converting a 17-year cumulative figure at any single average
# rate is meaningless — those rows miss the join and stay tier 3, which is correct.
fx_rates = spot_rates.unionByName(avg_rates)
fx_rates.write.parquet("data/bronze/fx_rates.parquet", mode="overwrite")

# TODO 2.6d: apply it. `value` always ends up USD; the as-filed figure moves to
# `value_raw`. Note every branch is guarded on `rate.isNotNull()` — a missed join
# must leave the fact INTACT and visibly non-USD (recoverable), never null it.
NEEDS_FX = (F.col("uom") != "USD") & F.col("rate").isNotNull()

facts_usd = (
    facts_silver
    .join(F.______(fx_rates), on=["uom", "ddate", "qtrs"], how="______")
    .withColumn("value_raw", F.when(NEEDS_FX, F.col("value")))
    .withColumn("uom_raw",   F.when(NEEDS_FX, F.col("uom")))
    .withColumn("fx_rate",   F.when(NEEDS_FX, F.col("rate")))
    .withColumn("value", F.when(NEEDS_FX, F.col("value") / F.col("rate"))
                          .otherwise(F.col("value")))
    .withColumn("uom",   F.when(NEEDS_FX, F.lit("USD")).otherwise(F.col("uom")))
    # A non-null `value_raw` is itself the "this was converted" marker, but make it
    # explicit for anyone reading the table who does not know that convention.
    .withColumn("value_source",
        F.when(F.col("value_raw").isNotNull(), F.lit("FX_DERIVED"))
         .otherwise(F.lit("AS_FILED")))
    .drop("rate")
)

# What you are accepting: `value` now mixes audited figures with your own estimates.
# `value_source` is what keeps that auditable. Your converted number will NOT reconcile
# to the filer's own USD disclosure — auditors use monthly averages weighted by the
# revenue actually earned in each month, and you have only the annual total. Worse, a
# group like Sony earns in many currencies and translates them into JPY first; you are
# restating that JPY aggregate at one JPY/USD rate, which is a well-defined number but
# not an estimate of Sony-under-USD-reporting. Fine for ranking companies uniformly.
# Never present it as the reported figure.

filings_silver.write.parquet("data/silver/filings_clean.parquet", mode="overwrite")
facts_usd.write.parquet("data/silver/financial_facts.parquet", mode="overwrite")
```

**Self-Check Assertions (Milestone 2):**
```python
# Verify nested struct dot-notation access works:
filings_silver.select("cik", "ticker", "company_name", "sector", "business_address.state", "filing_meta").show(5)

# Verify BroadcastHashJoin appears in physical plan:
filings_silver.explain()

# One row per (cik, form, fy, fp) — the Window collapsed the group. Note what this
# does NOT prove: an arbitrary pick within a tied group also yields one row, so this
# passes whether or not your ORDER BY is deterministic. Re-run the whole milestone and
# diff the output to test that separately.
assert filings_silver.groupBy("cik", "form", "fy", "fp").count().filter("count > 1").count() == 0

# Ticker coverage: 6,233 of the 7,495 CIKs that file a 10-K/10-Q/20-F match
# company_tickers.json. The remaining 1,262 (16.8%) are legitimately unlisted — the
# left join leaves their `ticker` null, and Milestone 3 has to decide what to do
# with them rather than let them pool into a single anonymous bucket.
filings_silver.filter(F.col("ticker").isNull()).select("cik").distinct().count()

# Run TODO 2.4 twice and confirm you get the SAME ticker for a multi-class CIK
# both times. 70858 (Bank of America) is a good test case.
filings_silver.filter(F.col("cik") == 70858).select("cik", "ticker").distinct().show()

# No filing should have been silently mislabelled by a null sic:
filings_silver.groupBy("sector").count().orderBy(F.desc("count")).show()
```

---

### Milestone 3: Gold Kimball Star Schema, Distributed Surrogate Keys & Spark SQL

**Skills practiced:** `F.monotonically_increasing_id()`, incremental batch ID offsetting (`+ previous_max_ID + 1`), `createOrReplaceTempView`, `spark.sql()`, `Window.partitionBy().orderBy()` / `F.row_number()` for Type 1 dimension loading, `ROW_NUMBER() OVER (PARTITION BY ... ORDER BY ...)`, `broadcast()`.

```python
filings_silver = spark.read.parquet("data/silver/filings_clean.parquet")
facts_silver = spark.read.parquet("data/silver/financial_facts.parquet")
tag_bronze = spark.read.parquet("data/bronze/tag.parquet")

# TODO 3.1: Build `dim_company` with unique distributed surrogate key `company_sk`
#
# A CIK appears once per filing, so across 7 quarters each company arrives ~6 times
# (max 15). Those rows are not identical: companies rename themselves and get
# reclassified. Measure it before you dedupe:
#     filings_silver.groupBy("cik").agg(
#         F.countDistinct("company_name").alias("names"),
#         F.countDistinct("sic").alias("sics")
#     ).filter("names > 1 OR sics > 1").count()
# 328 CIKs here report more than one name and 160 more than one `sic` — and 131 of
# those SIC changes cross a sector boundary, so `sector` moves with them. These are
# real reclassifications with a direction, not noise: Blink Charging files as sic
# 3790 through 2025 then 3690 from its 2026 10-K onward, moving it from
# "Manufacturing & Industrials" to "Technology". Array Technologies (3990 -> 3674)
# and Ainos (2834 -> 3577) do the same mid-dataset.
#
# `.dropDuplicates(["cik"])` keeps an arbitrary one of those rows. Every sector
# rollup downstream then depends on which row happened to survive, and re-running
# the pipeline can move companies between sectors — the same hazard TODO 2.4 makes
# you fix for tickers, one milestone later and with more at stake.
#
# Because the change has a direction, "pick any row" and "pick the latest row" are
# not just differently-arbitrary — one is wrong. Rank by `filed` descending within
# `cik` and keep rank 1, so the dimension carries each company's most recent name,
# SIC and sector. This is a Type 1 slowly-changing dimension: current state only,
# history overwritten. Tie-break on `adsh` so two filings submitted the same day
# still resolve deterministically.
#
# Note what this does NOT fix: a fact row from Blink's 2025 10-K now joins to a
# dimension that calls it Technology, so historical facts inherit present-day
# labels. That is the accepted trade-off of Type 1. If you need a sector rollup
# that is correct *as of* each filing, you need a Type 2 dimension with
# valid_from/valid_to and a surrogate key per version — out of scope here, but
# this is the moment where a reviewer will ask, so know the answer.
w_company = Window.______("cik").______(F.col("filed").______(), F.col("adsh"))

dim_company = (
    filings_silver
    .select("cik", "ticker", "company_name", "sector", "sic", "business_address",
            "form", "filed", "adsh")
    .withColumn("_rn", F.______().over(w_company))
    .filter(F.col("_rn") == ______)
    # `filer_type` from `form`, NOT from countryba/countryinc. Measured here:
    # BROOKFIELD BUSINESS CORP files a 20-F with `countryba = US`, and CLOOPEN GROUP
    # HOLDING has a null country. The filing regime is the reliable signal; the
    # address fields are not. Because this sits after the rank-1 filter it inherits
    # Type 1 semantics — the company's MOST RECENT regime, same as `sector`.
    .withColumn(
        "filer_type",
        F.when(F.col("form").______("20-F"), F.lit("FPI")).______(F.lit("DOMESTIC"))
    )
    .drop("_rn", "filed", "adsh", "form")
    .withColumn("company_sk", F.______())
)

# TODO 3.2: Practice Incremental Surrogate Key Offsetting
# Suppose a new batch of companies arrives (`new_companies_df`).
# Find the maximum `company_sk` in `dim_company` and assign IDs starting at `previous_max_id + 1`.
previous_max_id = dim_company.select("company_sk").rdd.______()[0]
# Example offset formula: F.monotonically_increasing_id() + previous_max_id + 1
#
# Two things to notice about monotonically_increasing_id():
#   - it guarantees increasing, not contiguous. The value encodes the partition
#     index in its high bits, so on a multi-partition DataFrame max(company_sk)
#     is far larger than the row count. Print both and compare.
#   - it is not stable across recomputation. If `dim_company` is re-evaluated
#     rather than read back from disk, the keys can differ. Which is why you
#     write the dimension to Parquet before anything joins to it.

# TODO 3.3: Build `dim_metric_tag` from `tag_bronze` (deduplicated on tag, version)
dim_metric_tag = (
    tag_bronze
    .filter(F.col("abstract") == 0)
    .select("tag", "version", "custom", "iord", "crdr", "tlabel")
    .dropDuplicates(["tag", "version"])
    .withColumn("tag_sk", F.______())
)

# TODO 3.4: Build `fact_fundamentals` joining `facts_silver` with `filings_silver` (on adsh)
# and `dim_company` (on cik) using broadcast() on the smaller dimension tables.
#
# `facts_silver` here is what TODO 2.6 wrote: it carries `uom`, `accounting_std`,
# `value_raw`, `uom_raw`, `fx_rate` and `value_source` alongside `value`. Keep all of
# them. `uom` and `value_source` are what stop a downstream query from summing a JPY
# figure into a USD total or quoting your FX estimate as the filer's own number, and
# `accounting_std` is what TODO 3.6 ranks on.
filing_keys = filings_silver.select("adsh", "cik", "form", "fy", "fp", "filed")

fact_fundamentals = (
    facts_silver
    .join(F.______(filing_keys), on="adsh", how="inner")
    .join(
        F.______(dim_company.select("cik", "company_sk", "ticker", "company_name",
                                    "sector", "filer_type")),
        on="cik",
        how="inner"
    )
)

dim_company.write.parquet("data/gold/dim_company.parquet", mode="overwrite")
dim_metric_tag.write.parquet("data/gold/dim_metric_tag.parquet", mode="overwrite")
fact_fundamentals.write.parquet("data/gold/fact_fundamentals.parquet", mode="overwrite")

# TODO 3.5: Register `fact_fundamentals` and `dim_metric_tag` as temporary SQL views.
fact_fundamentals.______("fundamentals")
dim_metric_tag.______("metric_tags")

# Before aggregating anything, look at the raw rows for ONE company. This is the
# §4 TODO 0.10 finding, now in SQL:
spark.sql("""
    SELECT adsh, tag, ddate, fy, fp, qtrs, value
    FROM fundamentals
    WHERE ticker = 'WMT' AND fp = 'FY' AND qtrs = 4
      AND tag = 'Revenues'
    ORDER BY adsh, ddate
""").show(truncate=False)
#   Q: how many rows, and how many distinct `ddate`?
#   Q: a 10-K restates the prior two years alongside the current one for
#      comparison. Which `ddate` is the year the filing is actually ABOUT?
#   Q: `fy` is constant across all of them. So `fy` identifies the FILING,
#      not the period a row measures. Which column identifies the period?

# TODO 3.6: Find the Top 15 companies by Annual Revenue.
#
# Given what you just saw, an aggregate like MAX(value) GROUP BY ticker is not
# "the biggest company" — it is "the biggest number anywhere in the filing,
# including the comparative years". For any company whose revenue declined, that
# silently returns an older year. Try it both ways and count the disagreements;
# on a full 7-quarter run it is a large fraction of the filings.
#
# So rank by `ddate` descending and keep only the most recent period. The subtlety is
# WHAT you partition by. Partitioning by (adsh, tag) fixes the comparative-years
# problem inside one filing and then hands it straight back, because a 7-quarter
# window spans two annual reporting cycles: 4,685 of the 5,986 companies with an
# annual 10-K here (78%) have filed more than one, covering two different fiscal
# years (4,665 filed exactly two; 20 filed three or more). Rank per filing and every
# one of those years survives to the GROUP BY, where MAX picks the largest — the
# older year again, for every company whose revenue fell.
#
# Partition by (cik, tag) instead. That collapses the company's entire filing history
# to its single most recent annual period, which is the question you actually asked.
# Tie-break on `filed` descending so an original and its restatement for the same
# `ddate` resolve deterministically.
#
# Be precise about what "most recent" then means: the most recent period that
# carries one of these three tags — which is not always the company's latest fiscal
# year. If a company's newest 10-K reports its top line under some other tag, the
# window silently falls back to an earlier year that does use one of the three.
# Measure it on your own run rather than trusting a number here:
#     compare each ranked company's winning `ddate` against the `period` of its
#     newest 10-K in `filings_silver`, and count the rows where they disagree.
# The window is behaving correctly given its candidate set — this is a consequence
# of the three-tag filter, not a bug in the ranking. But it is the kind of silent
# fallback worth stating explicitly: your "latest annual revenue" column is really
# "latest annual revenue expressed in one of three chosen tags".
#
# That leaves one more MAX, across the three tags, and it is the same mistake a third
# time. The three tags are NOT synonyms competing to describe one number — they can
# coexist in one filing measuring different things. 806 of the 24,310 annual-revenue
# (filing, period) groups here carry two or more of them, and 670 of those disagree;
# 248 disagree by more than 2x (counting only groups whose smaller value is non-zero
# — 14 more have a zero alongside a non-zero, where the ratio is undefined rather
# than large, and your own count will differ if you divide without checking).
# Rexford Industrial's FY2025 10-K reports `Revenues` =
# $1.003B (total rental income) alongside `RevenueFromContractWithCustomerExcluding-
# AssessedTax` = $589K (a narrow contract-revenue subset) — a 1703x spread. MAX gets
# that one right by accident. It is not reliably right: nothing in `MAX` knows which
# tag is the top-line total.
#
# Prefer the tags in a fixed order instead and take the FIRST one present per company,
# so the choice is declared rather than emergent. COALESCE over three conditional
# aggregates does this, or rank the tags with a CASE expression inside the window:
#     ORDER BY ddate DESC, CASE tag
#         WHEN 'Revenues' THEN 1
#         WHEN 'RevenueFromContractWithCustomerExcludingAssessedTax' THEN 2
#         ELSE 3 END
# then keep rn = 1.
#
# Rank `accounting_std` BEFORE `tag`. Measured across all 7 quarters: of the 5,856
# filings with a consolidated annual revenue row, 4,967 use `Revenues`, 881 use
# `Revenue` (the IFRS spelling), and 8 carry BOTH. In every one of those 8 the second
# tag is a CUSTOM filer extension (`version` == `adsh`), not IFRS — and in 3 of them
# the two values DISAGREE, with the extension reporting a smaller subtotal
# (0001731122-25-000185 FY2024: `Revenues` 6,886,665 vs `Revenue` 5,882,597).
# So the discriminator is standard-taxonomy-beats-extension, not US-GAAP-beats-IFRS.
# Ordering `accounting_std` first is also safe as an "IFRS only when US-GAAP is
# absent" fallback, because NO filer here carries both a us-gaap AND an ifrs revenue
# row — every collision is us-gaap vs. custom. Do NOT drop CUSTOM rows: some filers
# tag revenue only with an extension, so ranking it last keeps the company while
# still preferring a standard tag wherever one exists. Partitioning by `cik` alone — not (cik, tag) — leaves exactly one
# row per company, so there is no aggregate left to get wrong and no GROUP BY at all.
# Whichever you pick, state the precedence: that is the part that makes the number
# defensible to someone reading your resume bullet.
#
# Partition by `cik`, not `ticker`: `ticker` is null for 16.8% of filers, which would
# pool every unlisted registrant into one partition. The `ticker IS NOT NULL` filter
# below makes this a listed-company ranking — a decision, not an accident.
#
# Also drop the `fy = 2025` predicate you might reach for first. `fy`/`fp` are the
# filer's own fiscal labels, so a single `fy` value mixes companies whose years end
# in January, June and December — and `fy = 2025, fp = 'FY'` is nearly empty until
# the 2026 quarters are loaded, since those 10-Ks are filed in early 2026.
top_revenue_sql = """
    WITH ranked AS (
        SELECT
            cik,
            ticker,
            company_name,
            sector,
            value,
            accounting_std,
            value_source,
            ______() OVER (
                PARTITION BY ______
                ORDER BY
                    ______ ______,            -- most recent annual period first
                    CASE accounting_std       -- standard taxonomy beats extension
                        WHEN 'US-GAAP' THEN 1
                        WHEN 'IFRS'    THEN 2
                        ELSE 3                -- CUSTOM ranks last, never dropped
                    END,
                    CASE tag                  -- then declared tag precedence
                        WHEN 'Revenues' THEN 1
                        WHEN 'Revenue'  THEN 2
                        WHEN 'RevenueFromContractWithCustomerExcludingAssessedTax' THEN 3
                        ELSE 4
                    END,
                    filed DESC                -- then restatement over original
            ) AS rn
        FROM fundamentals
        WHERE fp = 'FY'
          AND qtrs = ______
          AND ticker IS NOT NULL
          AND tag IN ('Revenues', 'Revenue', 'RevenueFromContractWithCustomerExcludingAssessedTax', 'SalesRevenueNet')
    )
    SELECT
        ticker,
        company_name,
        sector,
        accounting_std,                   -- discloses the US-GAAP/IFRS mix
        value_source,                     -- AS_FILED vs FX_DERIVED
        ROUND(value / 1e9, 2) AS revenue_billions_usd
    FROM ranked
    WHERE rn = ______
    ORDER BY revenue_billions_usd DESC
    LIMIT 15
"""
spark.______(top_revenue_sql).show(truncate=False)
```

**Self-Check Assertions (Milestone 3):**
```python
# A surrogate key must be unique. It need not be dense:
assert dim_company.select("company_sk").distinct().count() == dim_company.count()
print("rows:", dim_company.count(), "| max company_sk:", dim_company.selectExpr("max(company_sk)").first()[0])

# The fact table must not have gained rows from the joins (no fan-out):
assert fact_fundamentals.count() <= facts_silver.count()

# A dimension must be one row per business key, and that row must be REPRODUCIBLE.
# Uniqueness alone would pass even with .dropDuplicates(["cik"]):
assert dim_company.count() == dim_company.select("cik").distinct().count()

# So assert determinism too — rebuild the dimension and confirm the same CIK still
# resolves to the same name and sector. Re-running TODO 3.1 must be a no-op:
rebuilt = (
    filings_silver
    .select("cik", "company_name", "sector", "filed", "adsh")
    .withColumn("_rn", F.row_number().over(w_company))
    .filter(F.col("_rn") == 1)
    .select("cik", "company_name", "sector")
)
assert rebuilt.join(
    dim_company.select("cik", "company_name", "sector"),
    on=["cik", "company_name", "sector"], how="inner"
).count() == dim_company.count()

# Quantify what the ddate ranking bought you: how many filings would report a
# different revenue figure without it? Write the query, then sanity-check a name
# you recognise against its published annual report.
```

---

### Milestone 4: Performance Engineering Benchmarks (For Your Resume Bullet Points)

**Skills practiced:** `.cache()`, `.persist(StorageLevel.MEMORY_AND_DISK)`, `.is_cached`, `.unpersist()`, `.explain()`, `@udf`, `@pandas_udf`, vectorized NumPy, native `F.when()`.

```python
import time
import numpy as np
import pandas as pd
from pyspark import StorageLevel
from pyspark.sql.functions import udf, pandas_udf

# TODO 4.0: Write `timed_best`, the helper every benchmark below uses.
#
# A single timing run measures the wrong thing in three different ways: the first
# Spark job in a session pays JVM startup and Catalyst codegen; the first read of a
# file pays cold OS page cache; and whichever variant runs first absorbs both, which
# flatters the one that runs second. Benchmarks 1-3 below are each a single run of
# two variants in a fixed order, so every ratio they print carries that bias.
#
# Fix it the same way for all of them: run an untimed warm-up, then time each
# variant n times and keep the FASTEST (the minimum, not the mean — the mean is
# dragged around by GC pauses and whatever else the laptop is doing).
def timed_best(fn, n=3, warmup=True):
    if warmup:
        fn()                      # untimed: pays JVM/codegen/page-cache cost once
    times = []
    for _ in range(n):
        t0 = time.time()
        fn()
        times.append(______)
    return ______(times)
#
# Pass a zero-argument callable, so the timer controls when the work happens:
#     t = timed_best(lambda: spark.read.parquet(p).count())
# Interleaving the variants would be better still (it cancels slow drift from
# thermal throttling), but alternating adds enough bookkeeping to obscure the point;
# warm-up plus min-of-n removes the large biases.

# ==============================================================================
# BENCHMARK 1: Explicit StructType Schema vs. inferSchema=True on 7 Quarters
# ==============================================================================
# TODO 4.1: Time two real ingestions.
# `spark.read.csv(...)` with an explicit schema launches NO Spark job — it only
# builds a logical plan, and returns in milliseconds. `inferSchema=True` launches
# a scan immediately, because it has to read the data to guess the types. Timing
# the two calls as written therefore compares a job against a no-op and reports a
# speedup of several hundred times, which is an artifact of laziness rather than a
# measurement. Add an action to BOTH so each one actually reads all 7 quarters.
#
# Laziness is not the only trap here. Run these two once each in this order and
# inference also absorbs the cold page-cache read of 5 GB of TSV, handing the
# explicit-schema run a warm cache it did not pay for. `timed_best` removes both
# effects; without it this benchmark overstates its own result.
t_infer = timed_best(lambda:
    spark.read.csv("data/raw/202*q*/num.txt", sep="\t", header=True, inferSchema=True).______()
)
t_explicit = timed_best(lambda:
    spark.read.csv("data/raw/202*q*/num.txt", sep="\t", header=True, schema=num_schema).______()
)

print(f"[Benchmark 1] Schema Inference: {t_infer:.2f}s | Explicit Schema: {t_explicit:.2f}s")
print(f"              speedup: {t_infer / t_explicit:.2f}x")
#   Q: inference reads the data twice (once to guess types, once for your action)
#      while the explicit schema reads it once. Does the measured ratio come out
#      near 2x? If it is much higher, what else is inference paying for?

# Then look at WHAT inference produced, not just how long it took:
spark.read.csv("data/raw/202*q*/num.txt", sep="\t", header=True, inferSchema=True).dtypes
#   Q: which column comes back as an integer that your explicit schema declares a
#      string?
#   Q: now check whether it actually breaks anything. F.length() on an integer
#      implicitly casts to string first, and every `ddate` in this dataset is 8
#      digits with no leading zero — so the TODO 1.4 check still passes. The cost of
#      inference here is the extra full scan, not a wrong answer. Where WOULD a
#      silently-integer date column bite you? (Think zip codes, CIKs with leading
#      zeros, and anything you intend to `F.split` or substring.)

# ==============================================================================
# BENCHMARK 2: Raw TSV vs. Parquet Predicate Pushdown & Column Pruning
# ==============================================================================
def read_tsv_filtered():
    return (
        spark.read.csv("data/raw/202*q*/num.txt", sep="\t", header=True, schema=num_schema)
        # TODO 4.1b: apply the same `valid_condition` from TODO 1.4 here, so this
        # side processes the identical row set Bronze kept. Without it you are
        # timing 25.8M rows against 25.8M-minus-quarantine.
        .filter(______)
        .filter((F.col("tag") == "Assets") & (F.col("uom") == "USD"))
        .select("adsh", "value")
        .count()
    )

def read_parquet_filtered():
    return (
        spark.read.parquet("data/bronze/num.parquet")
        .filter((F.col("tag") == "Assets") & (F.col("uom") == "USD"))
        .select("adsh", "value")
        .count()
    )

tsv_count = read_tsv_filtered()
pq_count = read_parquet_filtered()
t_tsv = timed_best(read_tsv_filtered)
t_pq = timed_best(read_parquet_filtered)

print(f"[Benchmark 2] Raw TSV Filter: {t_tsv:.2f}s | Parquet Pushdown Filter: {t_pq:.2f}s")
print(f"              rows: TSV={tsv_count} Parquet={pq_count}")
#   Q: the two counts are NOT equal. Why? (Look at what TODO 1.4 removed on the
#      way into Bronze.) Does that make the timing comparison unfair, and if so,
#      in which direction?
#
# Fix the comparison before you quote a ratio from it. Two separate problems:
#
# 1. UNEQUAL WORK. The TSV side still contains the rows TODO 1.4 quarantined, so it
#    is filtering a larger input than Parquet. Apply the same `valid_condition` to
#    the TSV read so both sides process the identical row set. Until you do, the
#    ratio flatters Parquet by whatever those 1.15M rows cost.
#
# 2. MISATTRIBUTION. This is labelled "pushdown & column pruning", but Spark's CSV
#    reader prunes columns too — `.select("adsh","value")` already avoids
#    materializing the other eight on both sides. So pruning is NOT what differs.
#    What actually differs is (a) columnar encoding and compression, so Parquet
#    reads far fewer bytes, and (b) row-group statistics, which let Parquet skip
#    whole blocks whose min/max exclude "Assets" — real predicate pushdown, which
#    CSV cannot do at all.
#
#    Isolate (b) from (a) by timing Parquet twice, with and without the filter:
#        t_pq_nofilter = timed_best(lambda:
#            spark.read.parquet("data/bronze/num.parquet").select("adsh","value").count())
#    If the filtered read is meaningfully faster than the unfiltered one, the
#    row-group skipping is real. If they are the same, your filter is not selective
#    enough to skip anything and the whole gain is columnar format.
#   Q: run .explain() on both and find the PushedFilters line. Does it list BOTH
#      predicates, or only one? (A pushed filter is a hint, not a guarantee — Spark
#      still re-checks it above the scan.)

# ==============================================================================
# BENCHMARK 3: Cold Read vs. Cached DataFrame (.cache / .is_cached / .unpersist)
# ==============================================================================
gold_df = spark.read.parquet("data/gold/fact_fundamentals.parquet")

# 8.7M rows will not sit in a default 1 GB heap. With the 4 GB driver from TODO 1.1
# .cache() fits. Below that it does NOT thrash: DataFrame `.cache()` is
# MEMORY_AND_DISK, not MEMORY_ONLY, so Spark spills the partitions that do not fit
# and reads them back from local disk. The failure mode is a quietly smaller speedup,
# not a collapse — which is harder to notice. Check `gold_df.storageLevel` and the
# Storage tab in the Spark UI for the fraction actually cached in memory.
#   gold_df.persist(StorageLevel.MEMORY_AND_DISK)   # same level, stated explicitly
#
# Be honest about what "cold" means here, too. The first .count() is cold to SPARK,
# but `data/gold/` was written minutes ago by Milestone 3, so it is almost certainly
# warm in the OS page cache — you are timing Parquet-decode-from-RAM against
# Spark-cache-from-RAM, not disk against memory. That is still a real measurement,
# just a smaller one than "cold vs cached" suggests. To make it a true cold read you
# would have to drop the OS cache between the two counts
# (`sudo sysctl -w vm.drop_caches=3`, which may not be available under WSL2).
# If you cannot, label the result "Spark-cold, OS-warm" and expect the low end of
# the range in the sanity table rather than orders of magnitude.

# TODO 4.2: Mark `gold_df` for caching, time the first .count() (populates cache),
# then time the second .count() (served from memory), verify .is_cached, and .unpersist()
#
# This is the ONE benchmark that must not use `timed_best`: its warm-up run would
# populate the cache, so the "cold" timing would measure a cached read and the
# ratio would collapse to ~1. The cold number here is inherently single-shot. If you
# want a repeated measurement, unpersist and re-read between reps instead.
gold_df = gold_df.______()

t0 = time.time()
gold_df.count()
t_cold = time.time() - t0

# The cached side CAN be averaged safely — the cache is already populated:
t_warm = timed_best(lambda: gold_df.count())

print(f"[Benchmark 3] Cold Count: {t_cold:.2f}s | Cached Count: {t_warm:.2f}s | is_cached={gold_df.______}")
print("              storage level:", gold_df.storageLevel)
#   Q: print the storage level before you unpersist. Is DataFrame .cache() really
#      MEMORY_ONLY, or something else? Compare against StorageLevel.MEMORY_AND_DISK.
gold_df.______()

# ==============================================================================
# BENCHMARK 4: Row-at-a-Time Python @udf vs. @pandas_udf vs. Native F.when()
# ==============================================================================
sample_facts = spark.read.parquet("data/gold/fact_fundamentals.parquet").select("adsh", "value")
# Cache before the warm-up count, not just read it. A bare .count() warms only the OS
# page cache; every timed variant below then still pays Parquet decode, which is
# shared overhead that shrinks the ratio you are trying to measure. Caching moves the
# read out of the comparison so the timings isolate UDF cost.
sample_facts = sample_facts.cache()
sample_facts.count()   # populates the cache; not billed to the first variant

# TODO 4.3: Write best_of(), a thin specialization of `timed_best` for this
# benchmark: it takes a COLUMN expression rather than a callable, and sends the
# result to a noop sink so nothing is written. A single timing run on a few million
# rows is dominated by JVM warmup and Arrow buffer allocation — enough to rank these
# three in the WRONG order. Run each variant n times and return the fastest.
# (You could instead call `timed_best(lambda: ...)` directly and delete this; the
# separate helper exists only to keep the three call sites below readable.)
def best_of(col, n=3):
    times = []
    for _ in range(n):
        t0 = time.time()
        sample_facts.withColumn("tier", col).write.format("noop").mode("overwrite").save()
        times.append(______)
    return ______(times)

# TODO 4.4: Decide ONE null policy and implement it in all three variants below.
# As drafted they disagree: the @udf returns "UNKNOWN", a .fillna(0) sends nulls to
# "UNDER_MILLION", and F.when() lets a null comparison fall through to .otherwise().
# A benchmark of three functions that compute different answers measures nothing.
# Note that Bronze already dropped null `value` rows, so the disagreement is latent
# here and would only surface if you reused these on unfiltered data — which is
# exactly how this kind of bug ships.

# 4A. Standard Python @udf
@udf(StringType())
def tier_py_udf(val):
    if val is None:
        return "UNKNOWN"
    elif val >= 1e9:
        return "BILLION_PLUS"
    elif val >= 1e6:
        return "MILLION_PLUS"
    else:
        return "UNDER_MILLION"

# 4B. TODO 4.5: Write the Vectorized @pandas_udf returning StringType().
# The point of a pandas_udf is that the whole batch is evaluated at once, in C.
# A Python `for` loop or list comprehension inside the function body defeats that
# entirely — you keep the per-row interpreter cost AND add Arrow serialization on
# top. Evaluate all the conditions over the array in one call instead.
# Hint: NumPy can pick between several condition/choice pairs in a single
# vectorized operation, with a default for rows that match none.
@______(StringType())
def tier_pandas_udf(s: pd.Series) -> pd.Series:
    v = s.______().to_numpy()
    return pd.Series(
        np.______(
            [v >= 1e9, v >= 1e6],
            ["BILLION_PLUS", "MILLION_PLUS"],
            default="______"
        )
    )

# 4C. Native Catalyst expression
tier_native = (
    F.when(F.col("value") >= 1e9, "BILLION_PLUS")
     .when(F.col("value") >= 1e6, "MILLION_PLUS")
     .otherwise("UNDER_MILLION")
)

t_py_udf = best_of(tier_py_udf(F.col("value")))
t_pd_udf = best_of(tier_pandas_udf(F.col("value")))
t_native = best_of(tier_native)

print(f"[Benchmark 4] Python @udf: {t_py_udf:.2f}s | @pandas_udf: {t_pd_udf:.2f}s | Native F.when: {t_native:.2f}s")

# TODO 4.6: Prove the three agree before you quote any ratio from them.
check = (
    sample_facts
    .withColumn("a", tier_py_udf(F.col("value")))
    .withColumn("b", tier_pandas_udf(F.col("value")))
    .withColumn("c", tier_native)
)
# Use the null-safe equality operator <=>, not <>. With `<>`, a NULL on either side
# makes the comparison NULL rather than true, so the filter drops the row and the
# assertion passes on exactly the disagreement you were trying to catch. It happens to
# be harmless today (Bronze dropped null `value`), which is precisely why it would
# survive into code where it is not.
assert check.filter("NOT (a <=> b AND a <=> c)").______() == 0
```

**Sanity Check (Milestone 4):** your absolute times depend on cores, RAM and disk,
and so do the ratios. The ranges below are rough expectations, not thresholds — they
were reasoned from what each benchmark does, not measured on your hardware. A result
outside one of them is a prompt to check the measurement, not proof it is wrong.

| Benchmark | Rough expectation | If you land far outside, check |
|---|---|---|
| 1 — inferSchema vs. explicit | ~2x (inference reads the file an extra time) | warm-up applied to both sides? A much larger ratio usually means the first run paid cold page-cache cost |
| 2 — TSV vs. Parquet | low single digits, highly dependent on filter selectivity | same row set on both sides? CSV prunes columns too, so a huge ratio points at format/compression, not pruning |
| 3 — cold vs. cached | a few times, up to an order of magnitude | is the "cold" read actually OS-warm? True disk-cold would be larger; OS-warm is the common case here |
| 4 — slowest vs. fastest variant | within a single order of magnitude; widens with row count and Python work per row | do all three compute identical output? Assert it before quoting a ratio |

---

## 6. Resume Bullet Points Template (Fill in with Your Benchmark Outputs)

Once you run Milestone 4, plug your exact numbers into these resume bullets. Quote
only ratios you measured with `timed_best()` (or `best_of()` for Benchmark 4) and can
reproduce on a second run — a number you cannot reproduce is a number you cannot
defend in an interview. Keep the row counts straight: the `num.txt` ingest is ~25.8M
rows across 7 quarters, while the Gold fact table lands near 8.7M after the currency,
consolidated-only and 10-K/10-Q/20-F filters.

Bullet 3 as drafted says "predicate pushdown and column pruning". Benchmark 2 does not
isolate pruning — Spark's CSV reader prunes columns too. Say "columnar Parquet with
predicate pushdown" instead, which is what you actually measured.

* **Bullet 1 (Architecture & Ingestion):**
  > *Architected a 3-tier Medallion Lakehouse (Bronze/Silver/Gold) in PySpark processing **25.8M SEC EDGAR XBRL financial statement records (2025–2026)**; enforced explicit `StructType` schemas over wildcard multi-quarter TSV dumps to eliminate 2-pass schema inference overhead (**X% faster ingestion**) and routed malformed records into a dead-letter quarantine table.*
* **Bullet 2 (Data Modeling & Complex Types):**
  > *Modeled a Kimball Star Schema (`fact_fundamentals`, `dim_company`, `dim_metric_tag`) over an 8.7M-row fact grain with distributed 64-bit surrogate keys (`monotonically_increasing_id`), nested `StructType`/`MapType` metadata, deterministic `Window`/`row_number` deduplication of restated filings, and `BroadcastHashJoin` ticker enrichment, eliminating shuffle bottlenecks across 25.8M ingested rows.*
* **Bullet 3 (Performance Engineering):**
  > *Benchmarked Catalyst physical execution plans (`.explain()`), achieving a **X× query speedup** via Parquet predicate pushdown and column pruning over raw TSVs, and reducing transformation latency by **Y%** by replacing row-by-row Python UDFs with native `pyspark.sql.functions` and vectorized Arrow `@pandas_udf`s.*
