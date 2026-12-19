# SEC EDGAR Financial Data Warehouse (2025–2026) — Guided PySpark DE Project

A resume-grade **Medallion Architecture (Bronze $\rightarrow$ Silver $\rightarrow$ Gold)** Data Engineering project built with PySpark over **all 7 available quarters of 2025–2026 U.S. SEC EDGAR Financial Statement Data Sets (`2025q1`–`2026q3`, ~25.8M numeric line items)** and SEC company ticker metadata (`company_tickers.json`).

> **How this document works.** Every coverage figure, tag list and threshold below was
> measured on this repo's Bronze parquet, not assumed. Gold is **two tables** —
> `dim_company` (firmographics) and `fact_financials` (**28 measures** — 23 canonical
> monetary metrics, 2 EPS, 3 share counts — plus **12 derived ratios**, one row per
> company-period, US-GAAP and IFRS tags coalesced) — and Silver stays long and complete
> as the system of record for anything those metrics do not cover.
>
> **Milestone 5** builds the full Kimball star on top: SCD Type 2 company dimension,
> conformed `dim_date` / `dim_filing` / `dim_metric`, grain-separated fact tables, and
> a long fact for data science. Read §"Schema theory" in Milestone 3 for why this data
> wants Kimball rather than Inmon or a snowflake.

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
├── sec_dw.md
├── _pyspark_sec.ipynb              # or 01_bronze.py … 04_benchmarks.py
├── .venv/
└── data/
    ├── raw/                           # datasets_dl.sh
    │   ├── 2025q1/ … 2026q3/          #   sub.txt, num.txt, tag.txt, pre.txt
    │   ├── fx/                        #   DEXJPUS.json, DEXCHUS.json, … (21 daily)
    │   ├── fx_monthly/                #   ARGCCUSMA02STM.json, … (6 monthly)
    │   ├── fx_ecb/                    #   PHP.json (Frankfurter, date-keyed map)
    │   ├── company_tickers_raw.json
    │   ├── company_tickers_lines.json
    │   ├── sic_code_list.html         #   scraped page (444 codes, 14 offices)
    │   └── sic_codes_lines.json       #   sic -> sector, industry
    ├── bronze/                        # Milestone 1
    │   ├── num.parquet/
    │   ├── sub.parquet/
    │   ├── tag.parquet/
    │   └── fx_rates.parquet/          #   Milestone 2 (TODO 2.6)
    ├── quarantine/                    # Milestone 1
    │   └── num_rejected.parquet/
    ├── silver/                        # Milestone 2
    │   ├── filings_clean.parquet/
    │   ├── financial_facts.parquet/
    │   └── per_share_facts.parquet/   #   TODO 2.5b (native currency, no FX)
    └── gold/
        ├── dim_company.parquet/           # Milestone 3 (Type 1 mart)
        ├── fact_financials.parquet/       #   "
        ├── dim_date.parquet/              # Milestone 5 (Kimball star)
        ├── dim_company_scd2.parquet/      #   "
        ├── dim_filing.parquet/            #   "
        ├── dim_metric.parquet/            #   "
        ├── fact_financials_annual.parquet/#   " flows
        ├── fact_balance_instant.parquet/  #   " instants
        └── fact_metric_long.parquet/      #   " DS / drill-down
```

---

## 1. Architecture & Data Flow

```mermaid
%%{init: {'themeVariables': {
  'primaryColor':'transparent',
  'clusterBkg':'transparent',
  'edgeLabelBackground':'transparent'
}}}%%
flowchart LR
    subgraph Raw["Raw Landing Zone (TSV & JSON)"]
        Z["2025q1..2026q3\n(sub, num, tag, pre .txt)"]
        T["company_tickers_lines.json"]
        C["sic_codes_lines.json\n(scraped SEC SIC list)"]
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
        S_PS["silver/per_share_facts.parquet\n(perShare datatype, native currency, no FX)"]
    end

    subgraph Gold["Milestone 3: Gold Layer (Narrow Analytics Mart)"]
        D_COMP["gold/dim_company.parquet\n(Surrogate ID, CIK, Ticker, SIC,\nsector + industry (SEC hierarchy),\nAddress Struct, filer_type, countryinc)"]
        F_FIN["gold/fact_financials.parquet\n(1 row per cik x period: 28 measures,\nUS-GAAP+IFRS coalesced, + 12 derived ratios)"]
    end

    Z -->|TODO 1: StructType &\nWildcard Read| Bronze
    T & C -->|JSON Read + Broadcast Join| Silver
    B_SUB & B_NUM & B_TAG -->|TODO 2: F.when, F.split, struct,\ncreate_map, broadcast, Window| Silver
    S_FIL & S_FACTS & S_PS -->|TODO 3: Tag->Metric Coalesce,\nWindow Ranking, Pivot & Spark SQL| Gold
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

echo "=== 3. Downloading & parsing the SEC SIC code list ==="
# Milestone 2 (TODO 2.2b) joins this to give every filing SEC's own `sector` (the
# Office column) and a precise `industry` title, replacing the hand-rolled `sector`
# ranges. No API key; same User-Agent rule as the rest of sec.gov.
SIC_HTML="data/raw/sic_code_list.html"

if [ ! -f "$SIC_HTML" ]; then
    curl -fL -H "User-Agent: ${USER_AGENT}" -o "$SIC_HTML" \
        "https://www.sec.gov/search-filings/standard-industrial-classification-sic-code-list"
fi

# There is NO csv/json endpoint for this list — it is an HTML page, so it has to be
# scraped. What the page actually contains, measured rather than assumed:
#   - one <table>, 445 <tr> rows = 1 header + 444 data rows
#   - the header row uses <td><strong>, NOT <th>, so you cannot find it by tag
#   - three columns: SIC Code | Office | Industry Title
#   - codes run 100..9995 and are UNIQUE (0 duplicates)
#
# Two traps, both of which silently corrupt the `sector` column:
#   1. HTML ENTITIES. Titles carry `&amp;` ("OIL & GAS"), offices too
#      ("Office of Energy & Transportation"). Unescape or you get literal "&amp;".
#   2. A NON-BREAKING SPACE (U+00A0). One office reads
#      "Office of Finance or\xa0Office of Crypto Assets" — the second "Office of" is
#      preceded by \xa0, not a space. A `\s`-based strip misses it, leaving TWO
#      variants of one office and a phantom 15th category. Normalise \xa0 to a plain
#      space BEFORE stripping; the two variants then collapse to one and the distinct
#      office count is 14, not 15.
#
# The strip removes every "Office of " occurrence, so the compound values stay
# readable: "Office of Finance or Office of Crypto Assets" -> "Finance or Crypto
# Assets". Two values carry no prefix at all and pass through untouched:
# "Industrial Applications and Services" (50 codes) and "Multiple Offices" (1).
python3 -c '
import json, re, html
with open("data/raw/sic_code_list.html", encoding="utf-8") as f:
    page = f.read()
table = re.search(r"<table.*?</table>", page, re.S).group(0)
rows = []
for tr in re.findall(r"<tr.*?</tr>", table, re.S):
    cells = [html.unescape(re.sub(r"<[^>]+>", "", c)).replace("\xa0", " ").strip()
             for c in re.findall(r"<td.*?</td>", tr, re.S)]
    # skips the header row and anything malformed: a data row has 3 cells and a
    # numeric code. Do not skip by index — the header is not guaranteed to be first.
    if len(cells) != 3 or not cells[0].isdigit():
        continue
    code, office, title = cells
    office = re.sub(r"\bOffice of\s+", "", office)
    rows.append({"sic": int(code),
                 "sector": re.sub(r"\s+", " ", office).strip(),
                 "industry": title})
assert len(rows) > 400, f"only {len(rows)} SIC rows parsed — the page layout changed"
assert len(rows) == len({r["sic"] for r in rows}), "duplicate SIC code in the list"
with open("data/raw/sic_codes_lines.json", "w", encoding="utf-8") as out:
    for r in rows:
        out.write(json.dumps(r) + "\n")
n_sec = len(set(r["sector"] for r in rows))
print(f"Wrote {len(rows)} SIC codes, {n_sec} distinct sectors, to data/raw/sic_codes_lines.json")
'

echo "=== 4. Downloading FRED daily FX series ==="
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

Beside the quarterly directories sit three JSON reference files that are NOT part of
SEC's bulk schema and behave differently from it: `company_tickers_lines.json`,
`sic_codes_lines.json` (TODO 2.2b) and the FX payloads. The quarterly TSVs are
immutable — a published quarter never changes — while these are current-state lookups
that can move under you between runs. Both get joined as broadcast dimensions in
Milestone 2; only the TSVs go through Bronze.

Each `data/raw/202*q*/` directory contains four tab-delimited (`.txt`) files. They form a
small relational schema: one filing header table, one tag dictionary, and two tables hanging
off both of them — `num.txt` holding the *values* and `pre.txt` holding the *presentation*.

```mermaid
%%{init: {'themeVariables': {
  'primaryColor':'transparent',
  'attributeBackgroundColorOdd':'transparent',
  'attributeBackgroundColorEven':'transparent'
}}}%%
erDiagram
    SUB {
        string adsh PK "accession number — the hub key"
        int    cik "company. NOT unique: ~6 filings each"
        string name
        int    sic
        string form "10-K, 10-Q, 20-F, 6-K, S-1, 11-K, ..."
        int    fy "the FILING's fiscal-year label"
        string fp "FY, Q1, Q2, Q3"
        int    period
        int    filed
        string accepted "timestamp — breaks `filed` ties"
        int    nciks "co-registrants on this submission"
        string _and_25_more "addresses, afs, wksi, instance, aciks"
    }
    TAG {
        string tag PK "composite with version"
        string version PK "taxonomy id, or `adsh` if filer-invented"
        bool   custom "1 = filer extension, not standard"
        bool   abstract "1 = a heading, carries NO value"
        string datatype "monetary / perShare / shares / pure"
        string iord "I = instant, D = duration"
        string crdr "C = credit, D = debit"
        string tlabel "human label"
        string doc "definition prose"
    }
    NUM {
        string adsh PK "FK -> SUB"
        string tag PK "FK -> TAG"
        string version PK "FK -> TAG"
        string ddate PK "period end, yyyyMMdd as TEXT"
        int    qtrs PK "0 = instant, 1-4+ = duration in quarters"
        string uom PK "USD, CNY, shares, pure, Rate, even BTC"
        string segments PK "NULL = consolidated. 8-part PK ends here"
        string coreg PK "NULL = parent, else a subsidiary"
        double value "THE NUMBER. null on 4.5% of rows"
        string footnote
    }
    PRE {
        string adsh PK "FK -> SUB"
        int    report PK "which statement within the filing"
        int    line PK "ordering within that statement"
        string stmt "BS 256,642 CF 232,738 IS 147,447 EQ 93,103 ..."
        bool   inpth "1 = parenthetical, not a face-value line"
        string rfile "H (HTML) on every row this quarter"
        string tag "FK -> TAG"
        string version "FK -> TAG"
        string plabel "the label AS RENDERED by this filer"
        bool   negating "1 = displayed sign-flipped"
    }

    SUB ||--o{ NUM : "adsh — 1 filing, ~487 facts"
    SUB ||--o{ PRE : "adsh — 1 filing, ~110 statement lines"
    TAG ||--o{ NUM : "(tag, version) — a definition, many values"
    TAG ||--o{ PRE : "(tag, version) — a definition, many placements"
    NUM }o--o{ PRE : "(adsh, tag, version) — MANY-TO-MANY, see below"
```

| File | Rows (2025q2) | Cols | Grain | In Bronze? |
|---|---|---|---|---|
| `sub.txt` | 7,009 | 36 | one filing | ✅ |
| `tag.txt` | 89,426 | 9 | one tag definition, per taxonomy version | ✅ |
| `num.txt` | 3,409,930 | 10 | one reported value | ✅ |
| `pre.txt` | 769,822 | 10 | one statement line | ❌ **never ingested** |

Every foreign key above was checked against 2025q2 and holds with **zero orphans in
either direction**. Three things the ERD is telling you that a box diagram cannot:

**`NUM`'s primary key is EIGHT columns.** Not `(adsh, tag)` — a single filing reports
the same tag for several `ddate`s (comparative years), several `qtrs` (Q1 vs YTD vs
FY), sometimes several `uom`, and once per segment. Every one of those columns is in
the key, which is exactly why `segments IS NULL` is a filter and not a deduplication.

**`NUM ↔ PRE` is many-to-many, not one-to-one.** Their `(adsh, tag, version)` key sets
are IDENTICAL — 692,225 each, zero orphans either way — which tempts you into joining
them. Do not: one tag can sit on up to 5 different statements in one filing, so the
join inflates rows up to 5×. That is the relationship drawn as `}o--o{` above, and it
is the reason `pre.txt` is the one file Bronze ignores.

**`TAG` is a dictionary, not a dimension.** It defines tags; it does not describe
companies or periods. Its value to this pipeline is a single column — `datatype` — which
is what keeps per-share figures out of the FX path in Milestone 2. Joining to it for
anything else costs a 7× fan-out (see the dedup warning in TODO 2.5b).

The orphan check in detail: all 7,009 `adsh` values in `num.txt` and `pre.txt` exist in
`sub.txt`, every `sub.adsh` has at least one row in both, and all 89,426 `(tag, version)`
pairs used by `num.txt` and `pre.txt` exist in `tag.txt`. So the archive is internally
consistent — you do not need orphan-rejection logic for these joins, only the
null-`value` quarantine of Milestone 1.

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
| `tag.txt` | `_18930 KB_` | one `_data point details and explanation_` | yes — `datatype` registry, see note |
| `pre.txt` | `_90509 KB_` | `_one line in a rendered SEC statement_` | no — never read |
| `readme.htm` | ~150 KB | SEC's own field dictionary | skim it once |

> **On `tag.txt`.** It is not a Gold dimension. Once
> Gold exposes canonical columns (`revenue`, `net_income`, …) nobody needs a lookup
> table to decode `RevenueFromContractWithCustomerExcludingAssessedTax`; the
> tag-to-metric mapping lives in `METRIC_TAGS` in Milestone 3, where it is
> version-controlled and testable.
>
> It is still **load-bearing for correctness**, though, which is why Milestone 1 lands
> it in Bronze. Its `datatype` column is the only thing in the whole dataset that
> distinguishes a per-share value from a monetary one — `num.txt` gives EPS a bare
> `uom` of `USD` or `CNY`, identical to a revenue total. Without that registry
> (TODO 2.5b) FX conversion silently mangles every non-USD EPS. `tlabel` and `doc`
> are also how you find out what an unfamiliar tag means, and `custom` tells you
> whether it is a standard element or a filer extension.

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

You can implement these milestones in a Jupyter notebook (`_pyspark_sec.ipynb`) or modular scripts (`01_bronze.py`, `02_silver.py`, `03_gold.py`, `05_warehouse.py`, `06_benchmarks.py`). In a notebook the imports carry across cells; if you split into scripts, each file needs its own imports and its own copy of `num_schema`.

**Reading order.** Milestones 1–3 build the working pipeline: Bronze, Silver, and a
pragmatic two-table Gold mart. **Milestone 5** then rebuilds Gold as a compliant
Kimball star (SCD2, conformed dimensions, grain-separated facts, a long fact for DS) —
it is the "proper data warehouse" layer, and it is where the dimensional-modeling
skills live. Milestone 6 benchmarks whatever you built.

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
# Milestone 6. Raise it here, once, rather than discovering it at Benchmark 3.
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

#### Bronze layer ERD — what Milestone 1 leaves on disk

Four tables, and the relationships are the ones SEC's own schema implies. Note what is
NOT enforced: Parquet has no foreign keys, so every edge below is a convention your
code has to honour. `num -> tag` is the dangerous one — it looks like a clean
`(tag, version)` lookup and is in fact a 1-to-many fan-out until you dedupe.

```mermaid
%%{init: {'themeVariables': {
  'primaryColor':'transparent',
  'attributeBackgroundColorOdd':'transparent',
  'attributeBackgroundColorEven':'transparent'
}}}%%
erDiagram
    SUB_BRONZE {
        string adsh PK "accession no, 1 row per filing"
        int    cik FK "company, NOT unique here"
        string name
        int    sic "null on 1,244 periodic filings"
        string form "10-K, 10-Q, 20-F, 6-K, S-1, ..."
        int    fy "the FILING's label, unreliable"
        string fp
        int    filed
        string accepted "timestamp, breaks filed ties"
        int    nciks "co-registrant count"
        string _and_26_more "addresses, afs, wksi, instance"
    }
    NUM_BRONZE {
        string adsh FK "-> SUB_BRONZE"
        string tag FK "-> TAG_BRONZE"
        string version FK "-> TAG_BRONZE, = adsh when custom"
        string ddate "yyyyMMdd STRING, not a date"
        int    qtrs "0 instant, 4 annual flow"
        string uom "USD, CNY, shares, pure, Rate, BTC"
        string segments "NULL = consolidated (41.8%)"
        string coreg "NULL = parent, not a subsidiary"
        double value
        string footnote
    }
    TAG_BRONZE {
        string tag PK "composite with version"
        string version PK "7x duplicated, MUST dedupe"
        bool   custom
        bool   abstract
        string datatype "monetary / perShare / shares"
        string iord "I instant, D duration"
        string crdr
        string tlabel
    }
    NUM_REJECTED {
        string adsh
        string tag
        double value "NULL, which is why it is here"
        string reject_reason "NULL_VALUE / BAD_ADSH / BAD_DDATE"
    }

    SUB_BRONZE  ||--o{ NUM_BRONZE   : "adsh — 1 filing, many facts"
    TAG_BRONZE  ||--o{ NUM_BRONZE   : "(tag, version) — AFTER dedupe"
    NUM_BRONZE  ||..o| NUM_REJECTED : "split, not joined — disjoint by value IS NULL"
```

| Table | Rows | Cols | Grain |
|---|---|---|---|
| `bronze/sub.parquet` | 46,484 | 36 | one filing |
| `bronze/num.parquet` | 24,674,920 | 10 | one tagged fact, per filing/period/unit |
| `bronze/tag.parquet` | 621,166 | 9 | one tag definition per taxonomy version |
| `quarantine/num_rejected.parquet` | 1,151,682 | 11 | one rejected fact |

`num` + `num_rejected` = 25,826,602, the raw `num.txt` line count. That identity is the
one assertion worth keeping: it proves the quarantine split lost nothing.

---


### Milestone 2: Silver Layer — Deterministic Dedup, Complex Types (`Struct`, `Map`, `Array`) & FX Normalization

**Skills practiced:** `.isin()`, `.between()`, `F.upper()`, `Window.partitionBy().orderBy()`, `F.row_number()`, `F.struct()`, `F.create_map()`, `F.split()`, `.getItem()`, `F.broadcast()`, `F.sequence()`, `F.explode()`, `F.last(ignorenulls=True)`, `rangeBetween`.

Silver's job is to make every row **comparable**: one filing per period, one currency,
one consolidated grain. It does **not** choose which metrics matter — that is Gold's job
(Milestone 3). Silver stays long/tall and keeps every tag.

```python
from pyspark.sql import Window
from pyspark.sql.types import StringType, IntegerType
import pyspark.sql.functions as F

sub_bronze = spark.read.parquet("data/bronze/sub.parquet")
num_bronze = spark.read.parquet("data/bronze/num.parquet")
tickers_df = spark.read.json("data/raw/company_tickers_lines.json")

# TODO 2.1: Filter `sub_bronze` to the PERIODIC FINANCIAL REPORTS, then reduce to one
# filing per (cik, form, fy, fp).
#
# Measured form distribution in Bronze (46,484 filings):
#   10-Q 28,310 · 10-K 10,706 · 20-F 2,042 · 6-K 1,219 · 11-K 799 · S-1/A 532
#   S-1 499 · 10-K/A 380 · 10-Q/A 346 · 40-F 272 · POS AM 265 · 20-F/A 117 · ...
#
# Which to keep, and why each one:
#   10-K / 10-Q      domestic annual + quarterly. The core.
#   20-F             annual report of a FOREIGN PRIVATE ISSUER — the direct peer of a
#                    10-K (Sony, Alibaba, Elbit). Excluding it silently makes this
#                    warehouse "US domestic only" while no column says so.
#   40-F             272 filings: Canadian MJDS annual reports. Same role as 20-F, and
#                    CAD is the #2 foreign currency here (192,074 rows). A filter of
#                    `form IN ('10-K','20-F')` drops these silently — include them.
#   10-KT            26 filings: TRANSITION reports, covering a stub period when a
#                    company changes fiscal year-end. Their `qtrs` is not 4, so they
#                    will not survive Gold's annual predicate — but keep them in Silver
#                    so the quarterly/other-duration analyses can see them.
#
# Deliberately EXCLUDED, each for a stated reason — write the reason down, because
# "I did not think about it" and "I decided against it" look identical in code:
#   6-K     1,219 filings. Foreign issuers' interim furnishing. It DOES carry XBRL in
#           this dataset, so a naive form filter lets it in — but 6-K has no stable
#           period grain (it is used for everything from earnings to press releases),
#           so it cannot be compared to a 10-Q. Exclude explicitly, not by accident.
#   11-K    799 filings. EMPLOYEE BENEFIT PLAN annual reports, tagged in the
#           `us-gaap-ebp` taxonomy (53,259 rows, 807 filings). These describe a 401(k)
#           plan's assets, not the company's. They are neither firmographic nor
#           corporate-financial.
#   S-1, S-1/A, S-4, S-4/A, F-1, F-1/A, F-4/A, POS AM
#           Registration statements. Their periods OVERLAP the annual reports that
#           follow, so including them duplicates facts for the same period.
#   8-K     69 filings. Event-driven, no periodic financials.
#
# AMENDMENTS are a real decision, not an oversight. 10-K/A (380), 10-Q/A (346) and
# 20-F/A (117) restate a period already filed. Two defensible policies:
#   (a) exclude them  -> Gold reports AS-ORIGINALLY-FILED figures
#   (b) include them, and let the `filed`-descending Window below prefer the
#       amendment -> Gold reports AS-RESTATED figures
# This plan takes (b), because an amendment exists precisely because the original was
# wrong. But note the trap the spec literature warns about and this dataset contains:
# many amendments restate only executive compensation or footnotes and carry ZERO
# financial rows. Those must NOT blank out the original's numbers. Policy (b) is safe
# here only because Silver dedupes FILINGS while Gold (TODO 3.4) coalesces per METRIC
# across filings — so a fact-less amendment simply contributes no candidate rows and
# the original's values survive. Verify that yourself in the Milestone 3 self-checks.
#
# Then reduce to one row per (cik, form, fy, fp). A company can file for the same
# period more than once; you want the one with the LATEST `filed` date, not an
# arbitrary one. `.dropDuplicates([...])` cannot express that — it keeps whichever row
# it happens to see first, and ordering the DataFrame beforehand does not influence it.
# Rank the rows inside each period with a Window instead and keep rank 1.
#
# `filed` is a date, not a timestamp, so it ties. Order by `accepted` then `adsh` after
# it so the result is reproducible run to run. Note the self-check below CANNOT catch a
# non-deterministic tie-break — it asserts one row per group, which an arbitrary pick
# also satisfies. Re-run the milestone and diff to test that separately.
# Every amendment form present in this dataset, measured:
#   S-1/A 532 · 10-K/A 380 · 10-Q/A 346 · S-4/A 247 · F-1/A 134 · 20-F/A 117
#   F-4/A 75 · 6-K/A 53 · 8-K/A 13 · 11-K/A 8 · 40-F/A 6 · 10-KT/A 1 · ...
# Include the amendments of forms already in scope — all four of them. Omitting
# `40-F/A` and `10-KT/A` silently drops 7 restatements.
PERIODIC_FORMS = ["10-K", "10-Q", "20-F", "40-F", "10-KT",
                  "10-K/A", "10-Q/A", "20-F/A", "40-F/A", "10-KT/A"]
```

| Form | Description |
| :--- | :--- |
| `10-K` | Annual report for U.S. domestic companies |
| `10-Q` | Quarterly report for U.S. domestic companies |
| `20-F` | Annual report for foreign private issuers |
| `40-F` | Annual report for Canadian issuers (MJDS) |
| `10-KT` | Transition report for U.S. companies changing fiscal year-end |
| `10-K/A` | Amended annual report (`10-K`) |
| `10-Q/A` | Amended quarterly report (`10-Q`) |
| `20-F/A` | Amended foreign annual report (`20-F`) |
| `40-F/A` | Amended Canadian annual report (`40-F`) |
| `10-KT/A` | Amended transition report (`10-KT`) |

```python
# ORDER OF OPERATIONS MATTERS HERE. `form_base` must exist BEFORE the window is
# applied, and the window must partition on `form_base`, NOT on `form`.
#
# Partitioning on `form` puts a 10-K and its 10-K/A in DIFFERENT window groups.
# Both then get `_rn == 1`, both survive, and the period is represented twice —
# which is exactly the duplication this step exists to remove. The self-check
# below groups by `form_base` and would fail, but only after Silver is already
# written. Partition on the same key you assert on.
filings_clean = (
    sub_bronze
    .filter(sub_bronze.form.______(PERIODIC_FORMS) & sub_bronze.cik.isNotNull())
    .withColumn("company_name", F.______(sub_bronze.name))
    # Strip the "/A" so an amendment and its original compete in the SAME window
    # group. Without this they land in different groups and both reach Gold.
    .withColumn("form_base", F.______(F.col("form"), "/A$", ""))
    .withColumn("is_amendment", F.col("form").______("/A"))
)

w_filing = Window.______(["cik", "form_base", "fy", "fp"]).______(
    F.col("filed").______(), F.col("accepted").desc(), F.col("adsh")
)

filings_clean = (
    filings_clean
    .withColumn("_rn", F.______().over(w_filing))
    .filter(F.col("_rn") == ______)
    .drop("_rn")
)

# TODO 2.2: Classify `sic` (4-digit integer) into a human-readable `sector` column
# using chained F.when() and .between() / .otherwise().
#
# READ FIRST: notes/clean-data-w-pyspark ch.II -> "Conditional DataFrame
#   Column Operations" (the whole .when/.otherwise chain), and ch.II ->
#   "DataFrame Column Operations" -> "Membership and range tests", which
#   already works the null-`sic` trap on this exact column.
#
# Order matters twice over. First, the narrow technology and pharma ranges must be
# tested BEFORE the wide 2000-3999 manufacturing range, or they are swallowed by it.
# Second: `sic` is null for some filings, and `.between()` on a null yields null,
# not False — so those rows fall all the way through to `.otherwise()` and get
# mislabelled. Catch null `sic` explicitly as the FIRST branch. This is not a corner
# case: 1,235 of the 41,505 filings you keep (2.98%) have no `sic`, and without the
# null branch every one of them is silently filed under "Other Services".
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

# TODO 2.2b: replace your `sector` with SEC's, and add `industry` beneath it.
#
# READ FIRST: notes/clean-data-w-pyspark ch.III -> "Performance
#   improvements" -> "Broadcasting", and ch.IV -> "Data validation" ->
#   "Validating via joins" / "Finding what failed validation — anti joins"
#   for the unmatched-code check.
#
# The chain you just wrote WORKS, and writing it was the point — chained `.when()`,
# `.between()` and the null trap are the skills this milestone practises. But the
# column it produces is a judgement you would have to defend, and SEC publishes its
# own. Measured on the 41,505 filings you keep, your ranges give:
#   Finance & Real Estate 25.0% · Healthcare & Pharma 17.7% · Other Services 15.6%
#   Manufacturing & Industrials 14.9% · Technology 12.4% · Retail 6.0%
#   Energy & Utilities 5.4% · Unknown 3.0%
# The weak spot is not the biggest bucket, it is the THIRD one: "Other Services" is a
# 15.6% catch-all that means "none of my ranges matched". SEC's grouping has no such
# residual — its largest sector is 12.7% and its catch-all ("Multiple Offices") is
# 4.2% — and it is CITABLE rather than merely defensible.
#
# So the hierarchy becomes three real levels, all keyed off one column:
#   sic        the 4-digit code          403 distinct in this dataset
#   sector     SEC's Office grouping      14 buckets   <- a usable chart axis
#   industry   SEC's exact title         444 values    <- drill-down only
#
# `datasets_dl.sh` §3 scrapes these to `data/raw/sic_codes_lines.json`, one record per
# code: {"sic": 7372, "sector": "Technology", "industry": "SERVICES-PREPACKAGED
# SOFTWARE"}.
sic_lookup = spark.read.json("data/raw/sic_codes_lines.json")

# RENAME BEFORE YOU JOIN. Both sides call the column `sector`, and `on="sic"` only
# coalesces the JOIN key — every other name collision survives into the result. You
# would end up with two `sector` columns, and `F.col("sector")` then raises
# AMBIGUOUS_REFERENCE on the next line you write. (That is the same trap TODO 5.5 hits
# with `cik`, arriving three milestones early.) Rename yours out of the way, keep it
# only long enough to compare, then drop it.
filings_clean = (
    filings_clean
    .withColumnRenamed("sector", "sector_ranges")        # yours, about to be dropped
    .join(F.______(sic_lookup), on="sic", how="______")  # broadcast + left
)

# LOOK AT THE DISAGREEMENT BEFORE YOU DROP ANYTHING. This is the one run of the chain
# above that earns its keep.
filings_clean.groupBy("sector_ranges", "sector").count() \
             .orderBy(F.desc("count")).show(25, False)
#
# Measured top rows, and read the 5th and 8th before anything else:
#   sector_ranges (yours)        sector (SEC's)              count
#   Healthcare & Pharma          Life Sciences                5135
#   Finance & Real Estate        Finance                      4329
#   Manufacturing & Industrials  Manufacturing                3770
#   Technology                   Technology                   3632
#   Finance & Real Estate        Real Estate & Construction   2560   <--
#   Retail & Wholesale Trade     Trade & Services             2495
#   Energy & Utilities           Energy & Transportation      2230
#   Other Services               Trade & Services             2229   <--
#
# Two things your ranges got wrong, now visible:
#   - Row 5: your single 6000-6799 range fused BANKING with REAL ESTATE. SEC keeps
#     them apart, and they are not comparable businesses — a REIT's balance sheet
#     looks nothing like a bank's. 2,560 filings were in the wrong peer group.
#   - Row 8: 2,229 filings your chain could only call "Other Services" — the catch-all
#     that means "none of my ranges matched" — are a real SEC sector, Trade & Services.
# The 2000-3999 manufacturing range has the same problem in miniature: 2834 is Life
# Sciences, 2800 is Industrial Applications, 3317 is Manufacturing, all one bucket
# to you.

# MEASURED BEFORE WRITING THE JOIN, which is the only reason a LEFT join is safe to
# reason about here: your filings use 403 distinct `sic` values and the SEC list
# covers **all 403** — zero unmatched codes. So the only nulls this join can produce
# are the 1,235 filings that have no `sic` at all.
#
# Still LEFT, and still assert. SEC retires codes between revisions; an INNER join
# would silently drop every filing on a retired code, and a dimension that loses rows
# to a reference-data refresh is the worst kind of quiet failure.
n_unmatched = filings_clean.filter(
    F.col("sic").isNotNull() & F.col("industry").______()          # isNull
).count()
assert n_unmatched == ______, f"{n_unmatched} filings carry a sic absent from the SEC list"

# Null `sic` gets the same word the chain above used, so "Unknown" means one thing
# across all three levels of the hierarchy.
filings_clean = (
    filings_clean
    .withColumn("sector",   F.______(F.col("sector"),   F.lit("Unknown")))
    .withColumn("industry", F.______(F.col("industry"), F.lit("Unknown")))
    .drop("sector_ranges")        # drop it ONLY after you have looked at the crosstab
)

# NOTE THE NULL ASYMMETRY YOU HAVE JUST CREATED, because it will confuse whoever
# queries this next: `sic` stays NULL on those 1,235 filings, while `sector` and
# `industry` read "Unknown". Both of these select the same rows —
#     WHERE sic IS NULL
#     WHERE sector = 'Unknown'
# — and someone will write one expecting the other. The columns are filled rather
# than left null because a dimension attribute that is null forces every consumer to
# handle it; "Unknown" is a value they can group by. `sic` stays null because it is a
# CODE, and inventing a code would be a lie.

# TODO 2.3: Pack address columns into a nested StructType `business_address` and
# filing metadata into a MapType `filing_meta`, then drop the old flat columns.
#
# READ FIRST: notes/pyspark-101 ch.II -> "Working with Structs" -> "Building
#   complex columns" (F.struct, F.create_map), plus "Maps" and "Accessing
#   nested fields" for dot access.
#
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

# TODO 2.4: Broadcast Join with `tickers_df` (columns: `cik_str`, `ticker`, `title`).
#
# READ FIRST: notes/clean-data-w-pyspark ch.II -> "Window Functions" ->
#   "Ranking with `row_number()`" for the deterministic pick, plus ch.III ->
#   "Performance improvements" -> "Broadcasting".
#
# One CIK can map to many tickers — preferred share classes, multiple common classes,
# and ETF issuers that register dozens of products under one CIK. Check before you
# write the join:
#     tickers_df.groupBy("cik_str").count().filter("count > 1").count()
# So reducing to one row per CIK is a CHOICE, and `.dropDuplicates(["cik"])` makes it
# for you at random: run it twice and you can get "BRK-A" then "BRK-B". Choose
# deterministically instead. The shortest ticker, tie-broken alphabetically, is a
# decent proxy for the primary common stock.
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

# TODO 2.5: Clean `num_bronze` — the CONSOLIDATED, CURRENCY grain.
#
# READ FIRST: notes/clean-data-w-pyspark ch.II -> "DataFrame Column
#   Operations" -> "Column string transformations" and "`ArrayType()` column
#   functions" (F.split + .getItem), then ch.II -> "Window Functions" ->
#   "Aggregates that keep every row" for the per-`adsh` counts behind
#   `accounting_std_filing`.
#
# ---- THIS IS THE MOST IMPORTANT FILTER IN THE PROJECT ----------------------
# Measured in Bronze over 24,674,920 rows:
#     segments IS NOT NULL   14,349,405  (58.2%)
#     segments IS NULL       10,325,515  (41.8%)
# A majority of the feed is SEGMENT detail — revenue by region, by product line, by
# reportable unit — sitting in the same table as the consolidated total. Summing
# without this filter does not inflate your numbers slightly; it more than doubles
# them, and the error is larger for exactly the big diversified companies a
# leaderboard puts on top.
#
# `coreg` is a SECOND, independent double-counting axis that most write-ups omit:
#     coreg IS NOT NULL         302,650 rows
# A co-registrant is a subsidiary filing inside the parent's submission (common for
# REITs with an operating partnership, and for guarantor structures). Its rows are
# consolidated-level for the SUBSIDIARY, so `segments IS NULL` alone lets them
# through and you get the parent and the subsidiary both claiming the same period.
# Require BOTH to be null.
#
# On the currency predicate. Do NOT filter to `uom == "USD"`: 20-F/40-F filers are in
# scope and many report in another currency entirely. Measured `uom` distribution:
#     USD 20,118,852 · pure 1,787,794 · shares 1,687,324 · CNY 193,576 · CAD 192,074
#     EUR 178,219 · GBP 71,311 · BRL 71,032 · KRW 46,127 · JPY 37,768 · MXN 35,302
#     ARS 30,124 · HKD 27,018 · Rate 25,910 · SGD 23,951 · ...
# A USD-only filter discards every figure Sony reports — Sony has ZERO USD facts.
#
# But do not drop the predicate either: `uom` also holds `shares`, `pure`, `Rate`,
# `USD/shares` AND — check for yourself — `BTC`, `XRP`, `ETC`. A crypto unit is not a
# currency and must never reach an FX conversion. Filter to a 3-letter uppercase
# alphabetic code and let TODO 2.6 decide what converts.
#
# NOTE a trap this predicate does NOT catch, and it is the nastiest one in Silver.
# You might assume per-share values carry a compound unit like `USD/shares`. They do
# NOT. Measured on the 152,286 `EarningsPerShareDiluted` / `DilutedEarningsLossPerShare`
# rows in Bronze, `uom` is the BARE currency:
#     USD 147,166 · CNY 1,403 · CAD 847 · EUR 757 · HKD 355 · BRL 307 · SGD 260 · ...
# So EPS passes IS_CURRENCY and lands in `facts_silver` looking exactly like a
# monetary total — and TODO 2.6 then divides it by the FX rate. A CNY EPS of 2.50
# becomes "0.35 USD per share", a number no filer discloses and that cannot be
# reconciled to anything. The rate itself is applied correctly; the row should never
# have been a candidate for conversion at all.
#
# `uom` cannot tell you the difference. `tag.txt` can: it carries a `datatype` column
# with 'monetary' (127,471 tags) and 'perShare' (855 tags) among its values. That is
# the discriminator, and it is the reason `tag.txt` earns its place in Bronze — not as
# a star-schema dimension, but as the registry that keeps per-share values out of the
# FX path. TODO 2.5b builds it.
#
# On `accounting_std`: `taxonomy` is the raw string. Collapse it to US-GAAP / IFRS /
# CUSTOM. Measured taxonomy families in Bronze:
#     us-gaap      21,538,175 rows / 43,726 filings
#     <adsh>        1,954,046 rows / 44,921 filings   <-- see below
#     ifrs          1,126,842 rows /  1,982 filings
#     us-gaap-ebp      53,259 / 807  ·  srt 2,486 / 496  ·  dei 112 / 42
#
# That second cohort is the important one, and it is easy to misread. For a
# COMPANY-SPECIFIC EXTENSION TAG, SEC sets `version` to the filing's own accession
# number — so `F.split(version, "/").getItem(0)` returns something like
# `0001628280-26-050307`, NOT an empty string. Verify it yourself:
#     num_bronze.filter(F.col("version") == F.col("adsh")).count()   # 1,954,046
# Those 1,954,046 rows are filer extensions, spread over MORE filings (44,921) than
# us-gaap itself, because nearly every filer invents at least one tag. This is why
# `taxonomy` cannot be a join key, and why the CUSTOM bucket must exist rather than
# being filtered away: the test for it is `version == adsh`, not a null or empty
# prefix. The IFRS prefix, for the record, is `ifrs` — NOT `ifrs-full`, which is the
# name used in the published IFRS taxonomy but not in SEC's `version` column.
#
# `version` is ROW-level, so `accounting_std` is too, and one value per row is NOT
# enough. 35,322 filings carry BOTH standard rows and extension rows. No single row
# determines a filing's taxonomy, and any rule that picks one misclassifies 17,173 of
# the 18,017 annual filings as CUSTOM. Build a SECOND, filing-level column by counting
# rows per taxonomy within each `adsh`. Only 23 filings carry both us-gaap and ifrs
# rows, so the tie-break is near-vacuous but must still be declared.
#
# Do not try to get this from `form`. A 20-F does not imply IFRS — Alibaba files
# `us-gaap` tags in CNY — so filer-regime and taxonomy are independent facts.
IS_CURRENCY = F.col("uom").rlike("^[A-Z]{3}$")   # excludes shares/pure/Rate/USD-per-share

# Codes that satisfy the regex but are not money. Crypto tickers, XUA (ADB unit of
# account) and the non-settlement USD variants must never reach an FX conversion. Keep
# the list explicit rather than trying to express "is a real currency" in a regex — a
# new ticker appearing is then a visible assertion failure in Milestone 2, not a
# silently converted number.
#
# Measured in Bronze `num`, the codes that pass IS_CURRENCY but are not currencies:
#     XRP 36 · ETC 18 · USS 4 · XUA 4 · USN 3 · BTC 2
# `USN` (US Dollar, next day) and `USS` (same-day funds, withdrawn) are ISO-registered
# but are not spot-tradeable, so no FX tier will ever hold a rate for them. XAU/XAG/XDR
# appear zero times in this snapshot and are listed as forward guards only.
#
# Lowercase tickers — `Xlm` 15, `Zec` 14, `Sol` 9, and the spelled-out `Bitcoin`,
# `Ethereum`, `Solana`, `Avalanche`, `Ripple` — already fail IS_CURRENCY's uppercase
# regex, so they need no entry here. Do NOT relax that regex to case-insensitive.
#
# This predicate cannot be delegated to the TODO 2.5b `datatype` split. The 15
# consolidated crypto rows in this snapshot are tagged `CryptoAssetNumberOfUnitsHeld`,
# `CryptoAssetNumberOfUnits` and `QuantityOfEthereumClassic`, and every one carries
# `datatype = 'decimal'` — not 'monetary', not 'perShare'. They are COUNTS OF COINS
# (1,565.49 BTC; 118,387,200 XRP), quantities denominated in nothing. A `decimal` row
# is invisible to a split that routes on 'monetary' vs 'perShare', so it lands in
# whichever branch is written as the residual. Exclude them here, before the split.
# These rows are NOT filtered out of `facts_silver`. They ride through TODO 2.6
# unconverted and get `value_source = 'NOT_A_CURRENCY'`, and the Milestone 2 self-check
# asserts they are still present. Dropping them here would hide a widening unit problem
# instead of surfacing it — the whole point of keeping the list hand-maintained.
NOT_A_CURRENCY = ["BTC", "XRP", "ETC", "XUA", "XAU", "XAG", "XDR", "USN", "USS"]
IS_CONSOLIDATED = F.col("segments").______() & F.col("coreg").______()

facts_silver = (
    num_bronze
    .filter(IS_CURRENCY & IS_CONSOLIDATED)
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
    .withColumn(
        "_n_usgaap",
        F.______(F.when(F.col("accounting_std") == "US-GAAP", 1)).over(Window.______("adsh"))
    )
    .withColumn(
        "_n_ifrs",
        F.______(F.when(F.col("accounting_std") == "IFRS", 1)).over(Window.______("adsh"))
    )
    .withColumn(
        "accounting_std_filing",
        F.when((F.col("_n_usgaap") == 0) & (F.col("_n_ifrs") == 0), F.lit("CUSTOM"))
         .when(F.col("_n_usgaap") >= F.col("_n_ifrs"), F.lit("US-GAAP"))
         .______(F.lit("IFRS"))
    )
    .______("version_parts", "_n_usgaap", "_n_ifrs")
)

# TODO 2.5b: build the per-share tag registry from `tag.txt`, and SPLIT the fact
# stream on it BEFORE any FX touches it.
#
# READ FIRST: notes/clean-data-w-pyspark ch.II -> "DataFrame Column
#   Operations" -> "Membership and range tests" (.isin, and why a collected
#   list must be unpacked).
#
# `datatype` lives in tag.txt at (tag, version) grain. Reduce it to a tag-level verdict.
# 10 tags appear as BOTH 'perShare' and 'monetary' across different taxonomy versions —
# a genuine ambiguity in the source, not a bug in your code. Resolve it conservatively:
# if ANY version of a tag calls it perShare, treat the tag as perShare everywhere. A
# per-share value wrongly sent through FX is a silently wrong number; a monetary value
# wrongly held back from FX stays visibly in its native currency and is recoverable.
# !!! READ THIS BEFORE JOINING TO `tag.parquet` AT ALL !!!
#
# `tag.txt` ships inside EVERY quarterly zip. Milestone 1 reads all 7 quarters with a
# wildcard, so Bronze's tag table contains the same standard tag up to 7 times:
#     tag_bronze.count()                                   # 621,166
#     tag_bronze.select("tag","version").distinct().count() # 580,918
# 13,879 (tag, version) keys are duplicated, and the multiplicity is exactly the
# 7-quarter fingerprint: 939 keys appear 7x, 2,807 appear 6x, 1,890 5x, 1,549 4x,
# 1,678 3x, 5,016 2x. A join from `num` to `tag` on (tag, version) without dedup
# therefore FANS OUT those fact rows up to sevenfold — silently multiplying the
# values an analyst later sums.
#
# This is the single easiest way to corrupt this pipeline, and nothing downstream
# would look obviously wrong: you would simply have too much of everything. Dedupe on
# the key FIRST, every time. The `.select(...).distinct()` below is doing that work
# for the per-share registry; any other use of `tag_bronze` needs its own
# `.dropDuplicates(["tag", "version"])`.
tag_bronze = spark.read.parquet("data/bronze/tag.parquet")

per_share_tags = (
    tag_bronze
    .filter(F.col("datatype") == ______)          # 'perShare'
    .select("tag").______()                        # distinct — collapses the 7x dupes
)

# `facts_silver` from TODO 2.5 still contains both kinds. Split it:
is_per_share = F.col("tag").isin(
    [r["tag"] for r in per_share_tags.collect()]   # 855 tags — safe to collect
)

# Measured split on this dataset: 9,256,614 monetary rows and 456,979 per-share rows.
facts_monetary = facts_silver.filter(______ is_per_share)   # goes to FX (TODO 2.6)
facts_pershare = (
    facts_silver.filter(is_per_share)
    # Keep the native currency and SAY so. This column is what stops a downstream
    # AVG(eps_diluted) from silently mixing a CNY figure into a USD mean.
    .withColumnRenamed("uom", "per_share_uom")
)

# TODO 2.6: FX Normalization — put every fact on a USD footing WITHOUT destroying the
# as-filed number.
#
# Three tiers. FX touches the MINIMUM number of rows:
#   Tier 1  the filer already supplied a USD row for that fact -> use it, no FX.
#           Alibaba files CNY *and* USD (its own translation); Elbit files USD
#           natively. Audited numbers beat anything you compute.
#   Tier 2  no USD row exists -> convert, into `value`, original pushed to `value_raw`.
#   Tier 3  no FX series for that currency -> leave the row untouched and non-USD.
#           Split this tier in two, because it holds two different problems:
#             NO_FX_SERIES    a real currency with no rate in ANY tier below. On
#                             daily series alone that is 25,511 rows across 13
#                             currencies — but READ ON before believing that number,
#                             because tiers B, C and D exist precisely to shrink it
#                             and they cover 8 of the 13:
#                               tier B monthly  ARS 8,223 · COP 3,322 · CLP 3,281
#                                               · ILS 2,392 · TRY 1,467 · IDR 640
#                               tier C peg      AED 678
#                               tier D ECB      PHP 836
#                             What is left after all four tiers is 5 currencies,
#                             4,672 rows: PEN 3,259 · VND 861 · KZT 540 · BDT 10
#                             · AFN 2. PEN alone is 70% of the residue, so "add a
#                             Peruvian sol source" is the single highest-value
#                             extension to this pipeline — see tier D's note on BCRP.
#                             Convertible in principle; no source wired up here.
#             NOT_A_CURRENCY  17 rows that pass the ^[A-Z]{3}$ regex but are not money:
#                             XRP 11 · ETC 2 · XUA 2 · BTC 2. These must NEVER be
#                             converted, no matter what source is added later.
#           Lumping them together means neither can be asserted on: a growing
#           NO_FX_SERIES count is a coverage gap worth chasing, while a growing
#           NOT_A_CURRENCY count means the unit filter needs tightening.
#
# ---- WHICH RATE ------------------------------------------------------------
# `qtrs` already tells you the fact's type, so key the rate off it:
#   qtrs == 0   a balance-sheet INSTANT -> period-end SPOT rate at `ddate`
#   qtrs >= 1   an income-statement FLOW -> AVERAGE of daily rates over the trailing
#               qtrs*3 months ending `ddate`
# That is IAS 21 / ASC 830. Using spot for a flow is wrong by several percent in a
# year when the currency moved. (Equity lines technically use HISTORICAL rates, which
# this dataset cannot support; that gap is why real translation differences land in
# OCI. Out of scope, but know it exists.)
#
# ---- GAP FILLING -----------------------------------------------------------
# FRED is business-daily. A fiscal year ending 2026-03-31 (a Saturday)
# has no observation, and an equi-join on `ddate` would silently DROP the fact — which
# looks identical to a company that does not exist. Carry the PRIOR business day's
# rate forward, never the next one: a forward-looking fill uses information that did
# not exist at the reporting date.
#
# ---- QUOTE DIRECTION -------------------------------------------------------
# the landmine. FRED names most series <foreign>US = foreign units
# per USD, but FOUR of the ones you need are quoted the other way. Normalize every
# series to FOREIGN-UNITS-PER-USD at load. Get this backwards on JPY and you are off
# by ~20,000x.
#   per-USD (divide):  JPY DEXJPUS · CNY DEXCHUS · CAD DEXCAUS · BRL DEXBZUS
#                      SGD DEXSIUS · HKD DEXHKUS · MXN DEXMXUS · KRW DEXKOUS
#                      MYR DEXMAUS · CHF DEXSZUS · TWD DEXTAUS · INR DEXINUS
#                      SEK DEXSDUS · NOK DEXNOUS · DKK DEXDNUS · ZAR DEXSFUS
#   USD-per-unit (INVERT at load):  EUR DEXUSEU · GBP DEXUSUK · AUD DEXUSAL · NZD DEXUSNZ
#
# `datasets_dl.sh` also fetches DEXTHUS (Thai baht). It matches ZERO facts in this
# dataset, so it is downloaded and never used. Harmless, but the series list and the
# actual coverage should agree — drop it, or keep it and know why it is there. Check
# before deleting from the script: a later quarter may well bring THB filers.
#
# COVERAGE, measured on the 9,256,614 consolidated monetary facts (per-share rows
# already split out by TODO 2.5b):
#     USD                       8,847,032
#     non-USD                     409,582   of which
#       covered by the 20 series   384,054   93.77%
#       NO_FX_SERIES                25,511    6.23%
#       NOT_A_CURRENCY                  17    0.004%
#
# Do not substitute a near-miss series. There is no ARS series, and DEXVZUS is the
# Venezuelan bolivar, not the Argentine peso — a 20x error waiting to happen.
#
# ---- CLOSING THE GAP -------------------------------------------------------
# Two more sources, each with a different rate quality.
#
# ---- TIER B ----------------------------------------------------------------
# FRED MONTHLY series. Six of the thirteen missing currencies have a monthly
# OECD-style series, current through 2026-10 and quoted foreign-per-USD like DEX*:
#     ARS ARGCCUSMA02STM   ·  COP COLCCUSMA02STM   ·  CLP CCUSMA02CLM618N
#     TRY CCUSMA02TRM618N  ·  ILS CCUSMA02ILM618N  ·  IDR CCUSMA02IDM618N
# `datasets_dl.sh` fetches these into `data/raw/fx_monthly/`. 106 observations each
# from 2018-01, which covers every `ddate` in scope. Worth 19,320 facts.
#
# These are MONTHLY AVERAGES, which is a genuine compromise: a `qtrs == 0` instant
# wants a period-end SPOT rate, and a monthly mean is not one. Two consequences to
# accept explicitly rather than hide:
#   - ARS is the worst case. Argentina ran three-figure annual inflation across this
#     window, so a monthly average applied to an annual flow carries a large and
#     unquantifiable error. The number is usable for ranking; it is not a restatement.
#   - the same monthly figure applies to every day in its month, so two filings with
#     period ends three weeks apart get the identical rate.
# This is why `fx_rate_quality` exists. Never let a MONTHLY_AVG row be read as though
# it were DAILY_SPOT.
#
# ---- TIER C ----------------------------------------------------------------
# HARD PEGS. A currency fixed to the dollar by central-bank decree needs no
# series at all — just the published parity. In this dataset exactly one gap currency
# qualifies:
#     AED  3.6725 AED/USD   UAE Central Bank, fixed since November 1997
# Verified against live rates: AED prints at exactly 3.6725, not a rounded market
# quote. 678 facts.
#
# Do NOT extend this list casually. HKD looks pegged but is a BAND (measured 7.78 to
# 7.84 across 2023-2026), so it must keep its daily series — a hardcoded 7.8 would
# be wrong by up to 0.5%. The test for a hard peg is that the rate does not move at
# all, not that it moves a little. Other true pegs (SAR 3.75, QAR 3.64, PAB 1.00)
# have no facts here; add them the same way if a later quarter brings them.
#
# ---- TIER D ----------------------------------------------------------------
# ECB via Frankfurter (no key). PHP only — FRED has neither a daily nor a
# monthly series for it, but Frankfurter spans 2017-12-29 to 2026-11-23. 836 facts,
# all PLDT Inc., converting 100%. Its payload is a date-keyed MAP, not an array, so
# it needs its own loader (TODO 2.6g).
#
# WHAT REMAINS UNCONVERTED, measured: 4,727 facts, 1.15%.
#     PEN 3,259 · VND 861 · KZT 540 · BDT 10 · AFN 2            = 4,672, no source
#     plus ~55 facts in COVERED currencies whose `ddate` predates that series'
#     FRED history (CAD · CNY · HKD · EUR · ARS · BRL · AUD)
# Only the first group is a real limit. The second shrinks as you pull more history:
# with `observation_start=2020-01-01` it is ~98 facts, with 2015-01-01 it is ~55. If
# you change that parameter, this line and the FINAL COVERAGE block above both move —
# which is the argument for asserting the SUM rather than hardcoding each tier.
# No free historical daily source was found for the first group. open.er-api.com
# carries all 166 currencies but serves LATEST rates only, which is useless for a
# historical join. PEN is the biggest remaining gap at 3,259 facts (Credicorp,
# Intercorp Financial, Cementos Pacasmayo, Auna) and would need Peru's central bank
# (BCRP), which publishes daily but has no clean JSON endpoint.
#
# FINAL COVERAGE, measured end to end:
#     NATIVE_USD      8,847,032      no conversion needed
#     DAILY_AVG         261,523      flows, trailing average of daily rates
#     DAILY_SPOT        122,481      instants, period-end daily rate
#     MONTHLY_AVG        19,320      tier B
#     PEGGED                678      tier C
#     NO_FX_SERIES        4,727      genuinely unconvertible here
#       ^ 4,672 of these are the 5 currencies NO tier covers:
#             PEN 3,259 · VND 861 · KZT 540 · BDT 10 · AFN 2
#         The remaining 55 are facts whose currency IS covered but whose `ddate`
#         predates the series history you downloaded, so the join finds no rate:
#             CNY 19 · HKD 14 · EUR 12 · ARS 5 · BRL 2 · AUD 2 · CAD 1
#         Note what that second list is NOT: every one of those currencies converts
#         thousands of other facts successfully. A currency appearing here is not a
#         broken tier — it is a handful of unusually old `ddate` values reaching past
#         `observation_start`. Diagnose by date range, not by currency. That part
#         moves with `observation_start` in datasets_dl.sh — pull more history and it
#         shrinks toward 4,672. A download parameter, not a data limit.
#
#         DO NOT WRITE 5,606 HERE, which is the number you get before tier D runs.
#         It still contains PHP's 836 facts, so listing it alongside ECB_DAILY_* 836
#         counts PHP twice and the column sums to 9,257,450 against a stream of
#         9,256,614 — an 836-row overcount. Two cross-checks catch it: the lines must
#         sum to `facts_monetary.count()`, and 409,582 - 4,727 - 17 = 404,838, which
#         is the converted total on the last line. Tier-by-tier tallies are easy to
#         double-count as you add tiers; assert the sum instead of eyeballing it.
#     NOT_A_CURRENCY         17      must never convert
#     ECB_DAILY_*           836      tier D — PHP only (561 flows + 275 instants)
#   -> 404,838 of 409,582 non-USD facts = 98.84% (was 93.74% on daily alone)
#      and the eight lines sum to 9,256,614, the whole monetary stream.
#
# READ THE SHAPE OF THAT TABLE BEFORE REUSING ITS NUMBERS. It is a partition of the
# monetary stream, but its rows come from TWO different columns. NATIVE_USD,
# NO_FX_SERIES and NOT_A_CURRENCY are `value_source` values; DAILY_AVG, DAILY_SPOT,
# MONTHLY_AVG, PEGGED and ECB_DAILY_* are `fx_rate_quality` values, and those five are
# SUBDIVISIONS of the single `value_source` value FX_DERIVED:
#     261,523 + 122,481 + 19,320 + 678 + 836 = 404,838 = FX_DERIVED
# So `ECB_DAILY_*` is a sibling of DAILY_AVG, not of NO_FX_SERIES. The eight lines sum
# correctly because the five quality tiers exactly replace FX_DERIVED — but never add
# FX_DERIVED itself to this list, and never read ECB_DAILY_* as a fourth `value_source`
# alongside the other three. The `value_source` table is only ever four rows:
#     AS_FILED 8,847,032 · FX_DERIVED 404,838 · NO_FX_SERIES 4,727 · NOT_A_CURRENCY 17
#
# On tier D being one currency: PHP is 836 facts, 0.2% of everything converted, and it
# gets a whole tier and a second rate source because FRED has no PHP series. That is
# the precedent, not an oddity — and the measured NO_FX_SERIES breakdown above names
# the next currency that deserves the same treatment. PEN is 3,259 facts, FOUR TIMES
# PHP's volume, still unconverted, with a known publisher (BCRP). Tier D is already
# built and proven; pointing it at PEN is the cheapest coverage win left here.

# TODO 2.6a: load the FRED payloads and normalize every series to foreign-per-USD.
# FRED returns {"observations":[{"date":...,"value":...}]} per series, so read the
# directory with a schema and recover `series_id` from the FILENAME — the payload
# does not repeat it.
# READ FIRST: notes/pyspark-101 ch.II -> "Working with Structs" ->
#   "Generating and flattening arrays" for F.explode over the observations
#   array. NOT IN THE NOTES: F.input_file_name() and F.regexp_extract() —
#   Spark docs for those two.
#
fx_raw = (
    spark.read.option("multiLine", True).json("data/raw/fx/*.json")
    .withColumn("obs", F.explode("observations"))
    .withColumn("series_id",
                F.regexp_extract(F.input_file_name(), r"([A-Z]+)\.json$", 1))
    .select("series_id",
            F.col("obs.date").cast("date").alias("date"),
            F.col("obs.value").alias("value"))
)

SERIES = {
    "DEXJPUS": "JPY", "DEXCHUS": "CNY", "DEXCAUS": "CAD", "DEXBZUS": "BRL",
    "DEXSIUS": "SGD", "DEXHKUS": "HKD", "DEXMXUS": "MXN", "DEXKOUS": "KRW",
    "DEXMAUS": "MYR", "DEXSZUS": "CHF", "DEXTAUS": "TWD", "DEXINUS": "INR",
    "DEXTHUS": "THB", "DEXSDUS": "SEK", "DEXNOUS": "NOK", "DEXDNUS": "DKK",
    "DEXSFUS": "ZAR",
    "DEXUSEU": "EUR", "DEXUSUK": "GBP", "DEXUSAL": "AUD", "DEXUSNZ": "NZD",
}
series_map = F.create_map(*[x for k, v in SERIES.items() for x in (F.lit(k), F.lit(v))])
INVERTED = ["DEXUSEU", "DEXUSUK", "DEXUSAL", "DEXUSNZ"]   # published as USD per unit

fx_daily = (
    fx_raw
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
# READ FIRST: notes/clean-data-w-pyspark ch.II -> "Window Functions" ->
#   "Forward-filling with `last(ignorenulls=True)`". It is this exact
#   pattern, including the unboundedPreceding frame and why no lookahead is
#   possible.
#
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
    # F.last(..., ignorenulls=True) over an unbounded-preceding window IS "most recent
    # observation at or before this date". No lookahead is possible, because the frame
    # never sees a future row.
    .withColumn("spot", F.______("rate_per_usd", ignorenulls=______).over(w_ffill))
)

# TODO 2.6c: build the rate table at (uom, ddate, qtrs) grain — the grain is what
# ENFORCES spot-for-instants and average-for-flows.
# THE JOIN-KEY TYPE TRAP. `ddate` in `num.txt` is a STRING formatted "yyyyMMdd"
# ("20250930"), because TODO 1.2 declared it StringType. `fx_date` here is a real
# DateType. Joining the two does NOT raise — Spark casts the string to date, fails,
# and yields null, so the left join matches NOTHING and every single FX conversion is
# silently skipped. `value_source` then says AS_FILED for rows that were never
# converted, which is worse than a crash because it looks like success.
#
# READ FIRST: notes/clean-data-w-pyspark ch.II -> "Window Functions" ->
#   "`rangeBetween()` and the numeric-ordering requirement" (the cast-to-
#   long-seconds trick) and "Frames — computing over a range of rows". NOT
#   IN THE NOTES: F.date_format().
#
# Verify the shape before trusting it:
#   facts_monetary.select("ddate").dtypes    # [('ddate', 'string')]
#   spot_rates.select("ddate").dtypes       # must also be string
#
# Format the date back to the SAME representation as the fact key. Do it here, once,
# rather than casting on both sides of the join.
spot_rates = fx_dense.select(
    F.col("currency").alias("uom"),
    F.______("fx_date", "yyyyMMdd").alias("ddate"),     # date_format -> string key
    F.lit(0).alias("qtrs"), F.col("spot").alias("rate"),
    F.lit("DAILY_SPOT").alias("fx_rate_quality"),
)

# WHICH DURATIONS GET AN AVERAGE. `qtrs` 1-4 are the ordinary cases, but stopping at
# 4 leaves money on the table. Measured on consolidated monetary facts, 694 have
# `qtrs > 4` — and the distribution is nothing like "inception to date":
#     qtrs=5 261 · qtrs=8 73 · qtrs=7 57 · qtrs=6 42 · qtrs=12 22 · ... tail to 68
# `qtrs = 5` alone is 38% of them. That is a FIFTEEN MONTH period, which is what a
# company reports when it changes its fiscal year end — a transition period, not a
# cumulative total. Averaging a rate over 15 months is the same arithmetic as over 12.
#
# Look at the tags before deciding, because the label matters more than the number:
#     TreasuryStockValueAcquiredCostMethod          62
#     StockRepurchasedAndRetiredDuringPeriodValue   38
#     ProceedsFromIssuanceOfCommonStock             24
# Those are cumulative SHARE BUYBACK and ISSUANCE programme totals — "repurchased
# since the board authorised this programme" — filed by AutoZone, Aon, Cable One,
# Bank of Hawaii. Mature large caps, not start-ups. `OrganizationalCostExpense` (7)
# is the genuine inception-to-date case and it is a rounding error.
#
# So extend to 8. Measured effect: of the 694, only **52 are non-USD** and therefore
# need FX at all (the other 642 are already USD). Going to `qtrs <= 8` converts 43 of
# those 52, and 43 of them are a single CAD filer at `qtrs = 5`.
#     qtrs<=8   43 of 52 non-USD   24-month window
#     qtrs<=12  45                 36 months
#     qtrs<=20  48                 60 months
#     qtrs<=80  52                 240 months
# The 9 left behind are EUR at 19/40/47/48 quarters and AUD at 16/20 — genuinely
# multi-year cumulative figures, where one average rate IS meaningless and tier 3 is
# the honest answer. Diminishing returns past 8 are steep; the cost is a wider
# `rangeBetween` frame per extra duration.
avg_rates = None
for q in [1, 2, 3, 4, 5, 6, 7, 8]:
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
        .select(F.col("currency").alias("uom"),
                F.date_format("fx_date", "yyyyMMdd").alias("ddate"),   # same string key
                F.lit(q).alias("qtrs"), "rate",
                F.lit("DAILY_AVG").alias("fx_rate_quality"))
    )
    avg_rates = part if avg_rates is None else avg_rates.unionByName(part)

# Durations past 8 quarters miss the join and stay tier 3. That is 9 non-USD facts
# (EUR at 19/40/47/48 quarters, AUD at 16/20) whose periods span four to twelve years;
# one average rate cannot represent those, so leaving them visibly unconverted is
# correct rather than lazy. Note this cutoff is a JUDGEMENT about rate meaningfulness,
# not a technical limit — the same loop would happily build a 68-quarter window.
# TODO 2.6e: TIER B — the six FRED MONTHLY series.
#
# READ FIRST: notes/clean-data-w-pyspark ch.II -> "DataFrame Column
#   Operations" -> "Date columns" for F.last_day(), then notes/pyspark-101
#   ch.II -> "Generating and flattening arrays" for the F.sequence +
#   F.explode day fill.
#
# A monthly observation is dated to the FIRST of its month but describes the whole
# month. Expand it so every day in the month carries that month's figure, which makes
# the join key identical in shape to tier A and means no special-casing downstream.
# `F.last_day()` gives the month's final day; sequence + explode fills the span.
MONTHLY_SERIES = {
    "ARGCCUSMA02STM":  "ARS",
    "COLCCUSMA02STM":  "COP",
    "CCUSMA02CLM618N": "CLP",
    "CCUSMA02TRM618N": "TRY",
    "CCUSMA02ILM618N": "ILS",
    "CCUSMA02IDM618N": "IDR",
}
monthly_map = F.create_map(
    *[x for k, v in MONTHLY_SERIES.items() for x in (F.lit(k), F.lit(v))]
)

# The filename regex must allow DIGITS — these IDs are not pure letters
# (`CCUSMA02CLM618N`), unlike the DEX* series. A letters-only pattern silently yields
# an empty series_id and every row maps to a null currency.
monthly_raw = (
    spark.read.option("multiLine", True).json("data/raw/fx_monthly/*.json")
    .withColumn("obs", F.explode("observations"))
    .withColumn("series_id",
                F.regexp_extract(F.input_file_name(), r"([A-Z0-9]+)\.json$", 1))
    .select("series_id",
            F.col("obs.date").cast("date").alias("month_start"),
            F.col("obs.value").alias("value"))
    .filter(F.col("value") != ".")
    .withColumn("currency", F.element_at(monthly_map, F.col("series_id")))
    .filter(F.col("currency").isNotNull())
    .withColumn("rate", F.col("value").cast("double"))
)

monthly_days = (
    monthly_raw
    .withColumn("d", F.______(F.______(
        F.col("month_start"), F.______("month_start"), F.expr("INTERVAL 1 DAY"))))
    .select("currency", F.date_format("d", "yyyyMMdd").alias("ddate"), "rate")
)

# One monthly figure serves every `qtrs`. That is the compromise made explicit: there
# is no separate spot-vs-average distinction available, so instants and flows get the
# same number and `fx_rate_quality` records that they did.
monthly_rates = None
for q in [0, 1, 2, 3, 4, 5, 6, 7, 8]:
    part = monthly_days.select(
        F.col("currency").alias("uom"), "ddate",
        F.lit(q).alias("qtrs"), "rate",
        F.lit("MONTHLY_AVG").alias("fx_rate_quality"))
    monthly_rates = part if monthly_rates is None else monthly_rates.unionByName(part)

# TODO 2.6f: TIER C — hard pegs. No series, just the decreed parity.
#
# READ FIRST: notes/clean-data-w-pyspark ch.II -> "DataFrame Column
#   Operations" -> "Where operations live — three homes" (F.lit), and ch.IV
#   -> "Data validation" -> "Complex rule validation" for the does-it-
#   actually-move peg test.
#
# Only add a currency here when the rate is FIXED, not merely stable. HKD is a band
# (7.78-7.84 measured) and must keep its daily series.
# Parities, not observations — a peg does not move, so there is no series to fetch
# and no forward-fill to do. Only AED converts anything in this snapshot: 1,129 bronze
# rows, 695 of them consolidated. The other three are carried anyway:
#   SAR  58 bronze rows, 0 consolidated — every one carries segments or coreg, so
#        IS_CONSOLIDATED drops them before FX. Present in the data, never converted.
#        Do not read "58 rows exist" as "58 rows convert"; check the consolidated
#        count before concluding a currency matters to this pipeline.
#   QAR  0 rows.    PAB  0 rows.
# Keeping them active costs only a few unused rows in `fx_rates` — a peg needs no
# upstream source — and the quarter a filer first reports QAR, it already works.
HARD_PEGS = {
    "AED": 3.6725,     # UAE Central Bank, fixed since November 1997
    "SAR": 3.75,       # Saudi Central Bank, fixed since June 1986
    "QAR": 3.64,       # Qatar Central Bank, fixed since July 2001
    "PAB": 1.00,       # Panama — balboa is 1:1 with USD by law
}

# Reuse the existing date spine so a pegged currency covers exactly the same days as
# everything else — no gaps, no rows the other tiers do not have.
peg_calendar = (
    spot_rates.select("ddate")
    .unionByName(monthly_days.select("ddate"))
    .______()                                  # distinct
)

peg_rates = None
for cur, parity in HARD_PEGS.items():
    for q in [0, 1, 2, 3, 4, 5, 6, 7, 8]:
        part = peg_calendar.select(
            F.lit(cur).alias("uom"), "ddate",
            F.lit(q).alias("qtrs"), F.lit(parity).alias("rate"),
            F.lit("PEGGED").alias("fx_rate_quality"))
        peg_rates = part if peg_rates is None else peg_rates.unionByName(part)

# TODO 2.6g: TIER D — ECB daily rates via Frankfurter, for currencies FRED lacks.
#
# READ FIRST: notes/pyspark-101 ch.II -> "Working with Structs" ->
#   "Accessing nested fields" (reading field names off an inferred schema).
#   NOT IN THE NOTES: F.map_from_arrays() — this loader is the one genuinely
#   new API in Milestone 2.
#
# PHP is the one currency here with no FRED series (daily or monthly) but a usable
# free daily source. Frankfurter serves ECB reference rates, needs no API key, and
# measured 2,278 observations spanning 2017-12-29 to 2026-11-23 — which starts
# EARLIER than FRED's 2020-01-02. Worth 836 facts, all of PLDT Inc.
#
# THE PAYLOAD SHAPE IS DIFFERENT, and this is the whole reason it needs its own
# loader. FRED returns an ARRAY under `observations`, so `F.explode` works directly.
# Frankfurter returns a MAP keyed by date:
#     {"base":"USD","rates":{"2019-01-02":{"PHP":52.552},"2019-01-03":{...}, ...}}
# There is no array to explode. Each date is its own STRUCT FIELD, so the field names
# must be read off the inferred schema and stacked into rows with
# `map_from_arrays` + `explode`. Inferring a schema with ~2,300 fields is slow but
# happens once.
ECB_CURRENCIES = ["PHP"]          # add more only if FRED genuinely lacks them

# The residue no tier reaches: real currencies, convertible in principle, no source
# wired up here. They stay non-USD and are labelled NO_FX_SERIES — expected, not a
# defect. Declared as a binding so the Milestone 2 unit guard can tell "a currency we
# knowingly do not cover" apart from "a unit we have never seen". Wiring up a PEN
# source (BCRP) removes 3,259 of the 4,672 rows; drop it from this set when you do.
NO_FX_EXPECTED = {"PEN", "VND", "KZT", "BDT", "AFN"}

ecb_raw = spark.read.option("multiLine", True).json("data/raw/fx_ecb/*.json")

# Pull the date field names out of the schema — these ARE the observation dates.
ecb_dates = [f.name for f in ecb_raw.schema["rates"].dataType.fields]

ecb_obs = None
for cur in ECB_CURRENCIES:
    stacked = (
        ecb_raw.select(F.______(F.______(                       # explode(map_from_arrays(
            F.array(*[F.lit(d) for d in ecb_dates]),
            F.array(*[F.col("rates.`%s`.%s" % (d, cur)) for d in ecb_dates]),
        )).alias("d", "rate"))
        .filter(F.col("rate").isNotNull())
        .select(F.lit(cur).alias("currency"),
                F.to_date("d").alias("fx_date"),
                F.col("rate").cast("double").alias("rate_per_usd"))
    )
    ecb_obs = stacked if ecb_obs is None else ecb_obs.unionByName(stacked)

# From here it is IDENTICAL to tier A: densify the calendar, forward-fill, then build
# spot for instants and trailing averages for flows. Frankfurter is business-daily
# like FRED, so the same gap-filling applies — and the quote direction is already
# foreign-per-USD when `base=USD`, so nothing needs inverting.
ecb_cal = (
    ecb_obs.groupBy("currency")
    .agg(F.min("fx_date").alias("d0"), F.max("fx_date").alias("d1"))
    .withColumn("fx_date", F.explode(F.sequence("d0", "d1", F.expr("INTERVAL 1 DAY"))))
    .select("currency", "fx_date")
)
ecb_dense = (
    ecb_cal.join(ecb_obs, ["currency", "fx_date"], "left")
    .withColumn("spot", F.last("rate_per_usd", ignorenulls=True).over(w_ffill))
)

ecb_spot = ecb_dense.select(
    F.col("currency").alias("uom"),
    F.date_format("fx_date", "yyyyMMdd").alias("ddate"),
    F.lit(0).alias("qtrs"), F.col("spot").alias("rate"),
    F.lit("ECB_DAILY_SPOT").alias("fx_rate_quality"))

ecb_avg = None
for q in [1, 2, 3, 4, 5, 6, 7, 8]:
    w_a = (Window.partitionBy("currency").orderBy(F.col("fx_date").cast("long"))
                 .rangeBetween(-(q * 91 - 1) * 86400, 0))
    part = (ecb_dense.withColumn("rate", F.avg("spot").over(w_a))
            .select(F.col("currency").alias("uom"),
                    F.date_format("fx_date", "yyyyMMdd").alias("ddate"),
                    F.lit(q).alias("qtrs"), "rate",
                    F.lit("ECB_DAILY_AVG").alias("fx_rate_quality")))
    ecb_avg = part if ecb_avg is None else ecb_avg.unionByName(part)

ecb_rates = ecb_spot.unionByName(ecb_avg)

# PRECEDENCE. A currency must appear in exactly ONE tier, or the join fans out and
# duplicates every fact for it. Assert that rather than assuming it.
fx_rates = (
    spot_rates
    .unionByName(avg_rates)
    .unionByName(monthly_rates)
    .unionByName(peg_rates)
    .unionByName(ecb_rates)
)

# Each currency carries at most a spot+avg PAIR from one source, so >2 distinct
# qualities means the same currency was loaded from two sources.
dupe_cur = (fx_rates.groupBy("uom")
            .agg(F.countDistinct("fx_rate_quality").alias("n_tiers"))
            .filter(F.col("n_tiers") > 2))
assert dupe_cur.count() == 0, "a currency appears in more than one rate tier"

fx_rates.write.parquet("data/bronze/fx_rates.parquet", mode="overwrite")

# TODO 2.6d: apply it. `value` always ends up USD; the as-filed figure moves to
# `value_raw`. Every branch is guarded on `rate.isNotNull()` — a missed join must
# leave the fact INTACT and visibly non-USD (recoverable), never null it.
# READ FIRST: notes/clean-data-w-pyspark ch.III -> "Performance
#   improvements" -> "Broadcasting" for the rate join, and ch.II ->
#   "Conditional DataFrame Column Operations" for the when/otherwise
#   ordering trap `value_source` depends on.
#
NEEDS_FX = (F.col("uom") != "USD") & F.col("rate").isNotNull()

facts_usd = (
    facts_monetary          # NOT facts_silver: per-share rows were split out in 2.5b
    .join(F.______(fx_rates), on=["uom", "ddate", "qtrs"], how="______")
    .withColumn("value_raw", F.when(NEEDS_FX, F.col("value")))
    .withColumn("uom_raw",   F.when(NEEDS_FX, F.col("uom")))
    .withColumn("fx_rate",   F.when(NEEDS_FX, F.col("rate")))
    .withColumn("value", F.when(NEEDS_FX, F.col("value") / F.col("rate"))
                          .otherwise(F.col("value")))
    .withColumn("uom",   F.when(NEEDS_FX, F.lit("USD")).otherwise(F.col("uom")))
    # ORDER OF OPERATIONS TRAP. `uom` was just overwritten to "USD" on every
    # converted row, so testing `uom != "USD"` here no longer finds them — the
    # converted rows would be labelled AS_FILED and the whole column becomes a lie.
    # Test `uom_raw`, which is non-null exactly on the rows that were converted, or
    # compute the label BEFORE rewriting `uom`.
    .withColumn("value_source",
        F.when(F.col("uom_raw").______(), F.lit("FX_DERIVED"))      # isNotNull
         .when(F.col("uom").______(*NOT_A_CURRENCY), F.lit("NOT_A_CURRENCY"))
         .when(F.col("uom") != "USD", F.lit("NO_FX_SERIES"))
         .______(F.lit("AS_FILED")))
    # `fx_rate_quality` arrives from the rate table and is only meaningful where a
    # rate was actually applied. Null it elsewhere so an unconverted row cannot be
    # read as DAILY_SPOT just because the join handed it a label.
    .withColumn("fx_rate_quality",
        F.when(F.col("uom_raw").isNotNull(), F.col("fx_rate_quality")))
    .drop("rate")
)

# TODO 2.5c: the SHARE COUNT stream. `uom == "shares"`, so these fail IS_CURRENCY and
# are not in the perShare registry either — a third category. A share count has no
# currency, so it must never touch an FX rate; carry it unconverted.
# READ FIRST: notes/clean-data-w-pyspark ch.II -> "DataFrame Column
#   Operations" -> "Filtering data" and "Where operations live — three
#   homes" (.startswith lives on the Column).
#
facts_shares = (
    num_bronze
    .filter(IS_CONSOLIDATED & (F.col("uom") == ______))        # "shares"
    .withColumn("accounting_std",
        F.when(F.col("version").startswith("us-gaap"), F.lit("US-GAAP"))
         .when(F.col("version").startswith("ifrs"), F.lit("IFRS"))
         .otherwise(F.lit("CUSTOM")))
)
facts_shares.write.parquet("data/silver/share_counts.parquet", mode="overwrite")

# TODO 2.7: carry `accounting_std_filing` ONTO the filings table before writing it.
#
# READ FIRST: notes/clean-data-w-pyspark ch.IV -> "Data validation" ->
#   "Validating via joins", and ch.III -> "Performance improvements" ->
#   "Broadcasting".
#
# READ THIS EVEN IF YOU SKIP THE REST OF MILESTONE 2. Without it, Milestone 5 dies.
#
# `accounting_std_filing` was computed in TODO 2.5 on the FACT stream — it is a window
# over `adsh` on `num_bronze`, because only the facts know which taxonomy a filing
# actually used. But it describes the FILING, not the fact, and `dim_filing` (TODO 5.3)
# selects it from `filings_silver`, where it has never existed:
#     AnalysisException: [UNRESOLVED_COLUMN.WITH_SUGGESTION] A column or function
#     parameter with name `accounting_std_filing` cannot be resolved.
# A filing-level attribute computed on the fact stream has to be joined back. Reduce
# it to one row per `adsh` first — it is constant within a filing BY CONSTRUCTION
# (the window partitions on `adsh`), but assert that rather than trusting it: if the
# assert ever fires, the window in TODO 2.5 has been changed and this join would
# silently fan out every filing.
std_by_filing = facts_silver.select("adsh", "accounting_std_filing").______()   # distinct

assert std_by_filing.groupBy("adsh").count().filter("count > 1").count() == ______, \
    "accounting_std_filing is not constant per adsh — the TODO 2.5 window changed"

filings_silver = filings_silver.join(
    F.______(std_by_filing), on="adsh", how="______"      # broadcast + left
)

# A LEFT join, not inner, and the nulls it produces are CORRECT. Measured: 30 filings
# come back null — periodic filings that contain zero consolidated currency facts, so
# they never appear in `facts_silver` at all (think a 10-K/A that restates only
# footnotes). An inner join would silently DROP those 30 filings from `dim_filing`,
# which is the opposite of what a provenance dimension is for.
#
# JOIN FROM `facts_silver`, NOT from `facts_monetary` or `facts_usd`. It matters by
# exactly 5 filings: 45,626 filings have a consolidated currency fact, but only 45,619
# have a MONETARY one, because 5 of the kept filings carry per-share figures and
# nothing else. Taking the standard from the post-split stream would call those 5
# filings "no taxonomy" when they plainly have one. The filing-level attribute belongs
# to the whole fact stream, so derive it before TODO 2.5b divides it.
n_no_std = filings_silver.filter(F.col("accounting_std_filing").isNull()).count()
print("filings with no consolidated facts (null accounting_std_filing):", n_no_std)   # 30

filings_silver.write.parquet("data/silver/filings_clean.parquet", mode="overwrite")
facts_usd.write.parquet("data/silver/financial_facts.parquet", mode="overwrite")
facts_pershare.write.parquet("data/silver/per_share_facts.parquet", mode="overwrite")
```

**Self-Check Assertions (Milestone 2):**
```python
# Nested struct dot-notation access works:
filings_silver.select("cik", "ticker", "company_name", "sector",
                      "business_address.state", "filing_meta").show(5)

# BroadcastHashJoin appears in the physical plan:
filings_silver.explain()

# One row per (cik, form, fy, fp). Note what this does NOT prove: an arbitrary pick
# within a tied group also yields one row, so it passes whether or not your ORDER BY
# is deterministic. Re-run the whole milestone and diff to test that separately.
assert filings_silver.groupBy("cik", "form_base", "fy", "fp").count().filter("count > 1").count() == 0

# The consolidated filter is the load-bearing one. Prove it moved the needle:
print("bronze rows:      ", num_bronze.count())                      # 24,674,920
print("consolidated only:", num_bronze.filter(IS_CONSOLIDATED).count())
# Expect ~41.8% survival. If you see ~100%, your filter is not firing and every
# aggregate downstream is inflated by segment detail.

# Non-currency units DO survive into `facts_usd` — unconverted and labelled. The
# `show(60)` below will list XRP, ETC, XUA, BTC, and that is correct. What must never
# happen is one of them being CONVERTED; that is asserted on `uom_raw` further down,
# under the FX coverage guard. Assert here only that nothing outside the declared list
# slipped past the regex:
facts_usd.select("uom").distinct().orderBy("uom").show(60)
# All four FX tiers, plus the declared non-currencies, plus the NO_FX_SERIES residue
# that TODO 2.6 leaves deliberately unconverted.
# NOTE `.values()` on the two FRED dicts: they are keyed by SERIES ID (`DEXJPUS`),
# and it is the VALUE that is the currency. `set(SERIES)` would build a set of FRED
# series IDs, which no `uom` can ever match — the guard would then fire on every
# legitimately converted currency. `HARD_PEGS` is keyed by currency, so it takes no
# `.values()`.
KNOWN_UNITS = (set(SERIES.values()) | set(MONTHLY_SERIES.values()) | set(HARD_PEGS)
               | set(ECB_CURRENCIES) | set(NOT_A_CURRENCY) | NO_FX_EXPECTED | {"USD"})
surviving = {r["uom"] for r in facts_usd.select("uom").distinct().collect()}
assert surviving <= KNOWN_UNITS, f"unrecognised unit in the FX stream: {surviving - KNOWN_UNITS}"

# FX must never have nulled a value:
assert facts_usd.filter(F.col("value").isNull()).count() == 0

# ============================================================================
# THE FX COVERAGE GUARD. Write this one even if every other check is skipped.
# ============================================================================
# The failure it catches is not hypothetical. `ddate` is a STRING in `num.txt` and a
# DateType in the FRED payload; join them without formatting and Spark casts, fails,
# yields null, and the left join matches NOTHING — 0 of 130,271 non-USD instants get
# a rate. No exception is raised. `value_source` reports AS_FILED for rows that were
# never converted, so the pipeline looks healthy and every non-USD figure is wrong.
#
# A row count cannot detect this (the left join preserves row counts exactly). Only a
# coverage ratio can.
facts_usd.groupBy("value_source").count().orderBy(F.desc("count")).show()
#   AS_FILED        8,847,032     native USD, no conversion needed
#   FX_DERIVED        404,838     converted across all FOUR rate tiers
#   NO_FX_SERIES        4,727     real currency, no source wired up
#   NOT_A_CURRENCY         17     must stay unconverted
#
# These four MUST sum to `facts_monetary.count()` = 9,256,614. Assert it rather than
# reading it, because a tier-by-tier tally is the easiest thing in this milestone to
# double-count: an earlier draft of this document reported NO_FX_SERIES as 5,606,
# which still included PHP's 836 facts even though tier D converts them, and listing
# both made the column overshoot the stream by exactly 836 rows.
assert (facts_usd.groupBy("value_source").count()
        .agg(F.sum("count")).first()[0] == facts_monetary.count())

# The quality split is the more useful view, because it says HOW each number was made:
facts_usd.groupBy("fx_rate_quality").count().orderBy(F.desc("count")).show()
#   null             8,851,776     AS_FILED + NO_FX_SERIES + NOT_A_CURRENCY
#   DAILY_AVG          261,523     tier A — flows, trailing average of daily rates
#   DAILY_SPOT         122,481     tier A — instants, period-end daily rate
#   MONTHLY_AVG         19,320     tier B — six FRED monthly series
#   PEGGED                 678     tier C — AED at 3.6725
#   ECB_DAILY_AVG          561     tier D — PHP flows
#   ECB_DAILY_SPOT         275     tier D — PHP instants
#
# The six non-null rows sum to 404,838 = FX_DERIVED above. If they do not, a tier
# either failed to load or is being counted twice. Note `null` here is NOT the same
# population as AS_FILED: an unconverted non-USD row has no rate quality either, so
# this bucket is the three non-converted `value_source` values added together.

n_non_usd = facts_usd.filter(
    (F.col("uom_raw").isNotNull()) | (F.col("uom") != "USD")
).count()
n_derived = facts_usd.filter(F.col("value_source") == "FX_DERIVED").count()
coverage = 100.0 * n_derived / n_non_usd
print("FX coverage: %.2f%% (%d of %d non-USD facts)" % (coverage, n_derived, n_non_usd))

# Measured 98.84% with all four tiers. The floor is set at 95 — above what daily
# alone achieves (93.74%), so it also catches tier B or C silently failing to load.
# A 0.00% result is the ddate join-key type bug.
assert coverage > 95.0, \
    f"FX coverage collapsed to {coverage:.2f}% — check the ddate join key types " \
    f"(string yyyyMMdd on BOTH sides), then whether fx_monthly/ actually loaded"

# Each tier must contribute. A silently-empty tier is the likely failure here: the
# monthly filename regex needs [A-Z0-9]+, and a letters-only pattern yields zero rows
# without erroring.
for q, floor in [("DAILY_SPOT", 100000), ("DAILY_AVG", 200000),
                 ("MONTHLY_AVG", 15000), ("PEGGED", 500),
                 ("ECB_DAILY_SPOT", 200), ("ECB_DAILY_AVG", 400)]:
    n = facts_usd.filter(F.col("fx_rate_quality") == q).count()
    assert n > floor, f"rate tier {q} contributed only {n} rows — did its source load?"

# A pegged rate must be EXACTLY the parity, never a market quote that drifted in.
# Check against HARD_PEGS rather than a literal: hardcoding AED's 3.6725 here passes
# only while AED is the sole active peg, and silently starts failing every SAR, QAR or
# PAB row the moment one converts.
peg_map = F.create_map(*[x for k, v in HARD_PEGS.items()
                         for x in (F.lit(k), F.lit(float(v)))])
assert facts_usd.filter(
    (F.col("fx_rate_quality") == "PEGGED")
    & (F.col("fx_rate") != peg_map[F.col("uom_raw")])
).count() == 0, "a PEGGED row carries something other than its declared parity"

# Crypto must NEVER be converted, whatever gets added to SERIES later:
assert facts_usd.filter(
    F.col("uom_raw").isin(*NOT_A_CURRENCY)
).count() == 0, "a non-currency unit was FX-converted"

# And the inverse: every NOT_A_CURRENCY row must still be present, not filtered away.
# Dropping them would hide a unit-filter problem rather than surface it.
assert facts_usd.filter(F.col("value_source") == "NOT_A_CURRENCY").count() > 0

# THE TAG FAN-OUT GUARD. `tag.txt` ships in all 7 quarterly zips, so Bronze holds
# duplicates. Prove you know the size of the problem before you ever join on it:
tb = spark.read.parquet("data/bronze/tag.parquet")
print("tag rows:", tb.count(), "| distinct (tag,version):",
      tb.select("tag", "version").distinct().count())          # 621,166 vs 580,918
assert tb.count() > tb.select("tag", "version").distinct().count(), \
    "expected duplicates — if this fails, check how Milestone 1 read tag.txt"
# And prove the per-share registry itself is deduped:
assert per_share_tags.count() == per_share_tags.distinct().count()

# Ticker coverage: ~6,233 of the CIKs that file a periodic report match
# company_tickers.json; the rest are legitimately unlisted. The left join leaves
# their `ticker` null, and Gold has to decide what to do with them rather than let
# them pool into one anonymous bucket.
filings_silver.filter(F.col("ticker").isNull()).select("cik").distinct().count()

# Run TODO 2.4 twice and confirm the SAME ticker for a multi-class CIK both times.
# 70858 (Bank of America) is a good test case.
filings_silver.filter(F.col("cik") == 70858).select("cik", "ticker").distinct().show()

# No filing silently mislabelled by a null sic:
filings_silver.groupBy("sector").count().orderBy(F.desc("count")).show()
```

#### Silver layer ERD — what Milestone 2 leaves on disk

Silver is still LONG. It keeps every tag, so the fact tables remain at one-row-per-fact
and nothing has been narrowed to a metric yet. The one structural change is that the
single `num` stream has been SPLIT THREE WAYS by unit type, because the three kinds of
number cannot share an FX rule:

```mermaid
%%{init: {'themeVariables': {
  'primaryColor':'transparent',
  'attributeBackgroundColorOdd':'transparent',
  'attributeBackgroundColorEven':'transparent'
}}}%%
erDiagram
    FILINGS_CLEAN {
        string adsh PK "1 row per (cik, form_base, fy, fp)"
        int    cik FK
        string company_name "F.upper(name)"
        string ticker "broadcast join, shortest per cik"
        int    sic FK "-> SIC_LOOKUP, null on 1,235"
        string sector "SEC Office, 14 buckets"
        string industry "SEC title, 444 values"
        string form_base "/A stripped — the dedup key"
        bool   is_amendment "the distinction form_base erased"
        string accounting_std_filing "joined back from facts (TODO 2.7)"
        struct business_address "country/state/city/zip"
        map    filing_meta "form/fp/filed, all string-valued"
        int    filed
        string _and_24_more
    }
    SIC_LOOKUP {
        int    sic PK "444 published, 403 present here"
        string sector
        string industry
    }
    FINANCIAL_FACTS {
        string adsh FK "-> FILINGS_CLEAN"
        string tag
        string version
        string ddate "still a yyyyMMdd STRING"
        int    qtrs
        string uom "always USD after tier 1-2"
        double value "USD. overwritten by FX"
        double value_raw "as-filed, NULL when no FX ran"
        string uom_raw "native ccy, NULL when no FX ran"
        double fx_rate
        string value_source "AS_FILED/FX_DERIVED/NO_FX_SERIES/NOT_A_CURRENCY"
        string fx_rate_quality "NULL unless a rate was applied"
        string accounting_std "row-level: US-GAAP/IFRS/CUSTOM"
        string accounting_std_filing "filing-level majority"
    }
    PER_SHARE_FACTS {
        string adsh FK "-> FILINGS_CLEAN"
        string tag "one of 855 perShare tags"
        string ddate
        int    qtrs
        string per_share_uom "NATIVE ccy — never FX'd"
        double value
    }
    SHARE_COUNTS {
        string adsh FK "-> FILINGS_CLEAN"
        string tag
        string ddate
        int    qtrs "0 outstanding, 4 wavg"
        string uom "always 'shares'"
        double value "unitless, no FX possible"
    }
    FX_RATES {
        string uom PK "composite"
        string ddate PK "yyyyMMdd STRING — matches the fact key"
        int    qtrs PK "0 spot, 1-8 trailing average"
        double rate "foreign per USD"
        string fx_rate_quality "which tier produced it"
    }

    FILINGS_CLEAN   ||--o{ FINANCIAL_FACTS : "adsh"
    FILINGS_CLEAN   ||--o{ PER_SHARE_FACTS : "adsh"
    FILINGS_CLEAN   ||--o{ SHARE_COUNTS    : "adsh"
    SIC_LOOKUP      ||--o{ FILINGS_CLEAN   : "sic — broadcast, 0 unmatched"
    FX_RATES        ||--o{ FINANCIAL_FACTS : "(uom, ddate, qtrs) — the 3-part rate key"
```

| Table | Rows | Grain | FX |
|---|---|---|---|
| `silver/filings_clean.parquet` | 41,505 | one filing per company-period | — |
| `silver/financial_facts.parquet` | 9,256,614 | one monetary fact | **converted to USD** |
| `silver/per_share_facts.parquet` | 456,979 | one per-share fact | **never** — native ccy |
| `silver/share_counts.parquet` | 598,032 | one share count | **never** — unitless |
| `bronze/fx_rates.parquet` | 706,635 | one rate per (ccy, day, duration) | the rate table itself |

Two things the diagram is making visible. **`FX_RATES` joins on three columns, not
one** — that composite key is what mechanically enforces spot-for-instants and
average-for-flows, so the accounting rule lives in the grain rather than in a
conditional. And **the three fact tables are disjoint, not a hierarchy**: a tag lands
in exactly one of them, decided by `tag.txt`'s `datatype` and `uom`, which is why
`per_share_facts` can never be accidentally FX-converted.

---

### Milestone 3: Gold Layer — Two Tables, 28 Measures, One Row Per Company-Period

**Skills practiced:** `F.monotonically_increasing_id()`, incremental surrogate-key offsetting, `F.coalesce()`, conditional aggregation (`F.max(F.when(...))`), `.groupBy().pivot()`, `Window.partitionBy().orderBy()` / `F.row_number()`, `createOrReplaceTempView`, `spark.sql()`, `F.broadcast()`.

#### Schema theory: which model this data wants, and why

Four names get thrown around — Inmon, Kimball, star, snowflake. They are not four
competing options; they are two different questions.

**Question 1: Inmon or Kimball?** This is about *where normalization lives*.

| | Inmon (top-down) | Kimball (bottom-up) |
|---|---|---|
| Shape | 3NF enterprise warehouse, then departmental marts | dimensional marts joined by conformed dimensions |
| Built for | integrating **many** source systems with conflicting definitions | serving **analytics** on business processes |
| Cost | every analyst query is a multi-table join | redundancy in dimensions |

In a Medallion lakehouse you do not pick one globally — **the layers already map onto
both.** Silver is Inmon-shaped: atomic, normalized, nothing discarded, one row per XBRL
fact, the single source of truth. Gold is Kimball-shaped: dimensional, denormalized,
built for the question rather than for the source.

That mapping is why a separate Inmon layer would be waste **here specifically**: you
have exactly **one** source system (SEC EDGAR) with an already-authoritative schema.
Inmon's 3NF layer earns its keep when you must reconcile a CRM, an ERP and a billing
system that disagree about what a "customer" is. You have no such conflict, so Silver
already does the job.

**Question 2: star or snowflake?** This is about *dimension shape*, and it only applies
once you have chosen Kimball.

- **Star**: dimensions sit flat, one hop from the fact.
- **Snowflake**: dimensions are themselves normalized into sub-dimensions
  (`dim_company` -> `dim_sic` -> `dim_sic_division`).

**Use a star. Do not snowflake this.** The only real candidate is the SIC hierarchy,
and after TODO 2.2b it is a genuine three-level one maintained by SEC rather than
something this project invented:

```
sic  (403 distinct here, 444 published)  ->  sector (14)  ->  industry (444, 1:1 with sic)
```

That is textbook outrigger bait: pull `sector` and `industry` into a `dim_sic` of 444
rows and have `dim_company` carry only the code. Three reasons not to, in increasing
order of how much they matter:

1. **It saves nothing.** Parquet dictionary-encodes repeated strings, so `sector`
   repeated across 7,658 dimension rows costs almost nothing. The join it adds to
   every sector query, by contrast, is paid forever by every consumer.
2. **The hierarchy is not maintained by a separate system in any useful sense.** SEC
   revises the list, but this project snapshots it as a file, so there is no live
   source to stay normalized against. Kimball's rule for snowflaking — enormous
   dimension, or externally-maintained hierarchy — is met by neither.
3. **The decisive one: SCD2 already solves point-in-time classification, and only if
   you flatten.** `sic` is in `SCD2_ATTRS` (TODO 5.2), and `sector` and `industry` are
   pure functions of it, so a flattened `dim_company_scd2` can already answer "what
   sector was this company in when it filed" — the 158 reclassifications measured in
   TODO 3.1 each open a version for free. An outrigger would have to be Type 2 in its
   own right to answer the same question; a Type 1 `dim_sic` would silently rewrite
   every historical company's sector the next time SEC revises the list. You would be
   adding a join to every query AND a second slowly-changing-dimension problem, in
   order to normalize 444 rows.

**Flatten the SIC hierarchy into `dim_company`.**

> **Verdict for this project:** Silver = normalized atomic layer (Inmon-inspired).
> Gold = **Kimball star schema**, flat conformed dimensions, no snowflaking.

**What makes a Gold layer actually Kimball**, and where this document stands:

| Kimball requirement | Status here |
|---|---|
| Declared grain, stated before anything else | ✅ "one row per (cik, ddate)", asserted in a self-check |
| Fact surrounded by conformed dimensions | ⚠️ one dimension (`dim_company`); see below |
| Surrogate keys on dimensions | ✅ `company_sk` |
| Facts reference dimensions by surrogate key | ❌ the fact carries natural key `cik` |
| A date dimension | ❌ `period_end` / `fiscal_year` are degenerate attributes on the fact |
| One grain per fact table | ⚠️ flows (`qtrs=4`) and instants (`qtrs=0`) are merged |
| Slowly-changing dimension policy, declared | ✅ Type 1, with the trade-off written down |
| Additive facts | ⚠️ the 23 canonical monetary metrics are additive within a period; the 12 derived ratios, EPS and `shares_outstanding` are NOT — `dim_metric.is_additive` (TODO 5.4) is what encodes this |

So the two-table design in this document is **dimensionally modelled but not fully
Kimball-compliant** — closest to what Kimball calls a *consolidated fact table*, and
what the modern-stack world calls an OBT-leaning mart. That is a deliberate trade for
usability, and you should be able to say so precisely rather than claim "star schema"
and get caught. The gaps, with what each would cost to close:

1. **`dim_date`** — 234 distinct period-end dates across **13** distinct fiscal
   month-end patterns (1231: 39,430 filings · 0331: 26,539 · 0630: 20,643 · 0930:
   11,530 · 0131: 3,678 …). A date dimension is how you answer "compare everyone's Q3"
   when fiscal years end in eight different months. This is the most defensible
   addition.
2. **Surrogate-key-only fact references** — mechanical: join `dim_company` and swap
   `cik` for `company_sk`. Costs a join; buys textbook compliance and insulation from
   a CIK ever being reassigned.
3. **Split the fact by grain** — `fact_financials_annual` (flows) and
   `fact_balance_instant` (instants), plus a joined view for BI. Correct by the book;
   costs analysts one extra join unless you ship the view.
4. **SCD Type 2 on `dim_company`** — and the data genuinely asks for it: measured on
   7,658 CIKs, **377** changed name, **389** changed filer status (`afs`), **227**
   changed state, **179** changed SIC. Type 1 is actively discarding real history. With
   SCD2 a 2025 fact joins to the company as it was *then*.
5. **`dim_filing` for provenance** — **57,178 of 88,630** `(cik, ddate)` groups draw

   facts from more than one filing. Right now "which filing did this number come from"
   is unanswerable from Gold. This is the gap a quant or auditor notices first.
6. **A long fact table beside the wide one** — `fact_metric_long` at
   (cik, ddate, metric) grain lets DS pull arbitrary metrics without going back to
   Silver, while BI keeps the wide table. Two facts sharing conformed dimensions is
   Kimball's **enterprise bus architecture**, and it is the clean answer to "serve BI
   *and* DS from one warehouse".

Items 1–6 are what **Milestone 5** builds. Milestone 3 is the pragmatic two-table
mart, because it is genuinely what you want for BI and because building the compliant
star on top of it teaches more than skipping straight to the answer.

---

#### Why this Gold looks different from the usual one

The obvious Gold layer is a Kimball star with a **long** fact table: one row per
(filing, tag, period), plus a `dim_metric_tag` so you can look up what each tag means.
That is a faithful warehouse of the source. It is also close to **unusable**, and the
reason is worth stating precisely:

- The long fact table has roughly **500 distinct tags** with meaningful coverage, most
  of which are capital-structure plumbing. Measured by how many companies report them,
  the top of the list includes `RetainedEarningsAccumulatedDeficit` (86.8%),
  `CommonStockSharesAuthorized` (68.9%), `CommonStockParOrStatedValuePerShare` (67.4%)
  and `AdjustmentsToAdditionalPaidInCapitalSharebasedCompensationRequisiteService-`
  `PeriodRecognitionValue` (42.8%). **High coverage does not mean analytically useful.**
  A "top 40 tags by coverage" rule fills your warehouse with par values and APIC
  adjustments.
- Every query against it must re-derive the same four things: filter to the
  consolidated grain, pick the right period out of the inline comparative years, choose
  among competing tags for the same concept, and avoid mixing currencies. Four chances
  to get it wrong, in every query, forever.
- Worst of all, the tag a company uses is not predictable. **Apple files no `Revenues`
  row at all** — its FY2025 top line is tagged
  `RevenueFromContractWithCustomerExcludingAssessedTax` ($416.161B). A `Revenues`-first
  query returns null for Apple.

So Gold here does the hard work ONCE and hands the analyst a table where
`SUM()` and `GROUP BY` are safe. Two tables:

| Table | Grain | Purpose |
|---|---|---|
| `dim_company` | one row per `cik` | firmographics: name, ticker, sector, SIC, address, filer regime |
| `fact_financials` | one row per (`cik`, `ddate`) | 28 measures, wide (23 monetary + 2 EPS + 3 share counts) + 12 derived ratios |

There is no tag dimension in Gold. A `dim_metric_tag` exists only to explain tag names
to someone querying a long fact table; once Gold exposes canonical columns, nobody
needs to look up what `RevenueFromContractWithCustomerExcludingAssessedTax` means. The
tag-to-metric mapping lives in code (TODO 3.3), where it is version-controlled and
testable, instead of in a dimension nobody joins to. Milestone 5 introduces
`dim_metric` — keyed on the canonical metric, not the raw tag — once the long fact
makes metrics rows again.

#### The metrics, and why these ones

Every candidate was measured against the companies that file an annual report, on the
consolidated currency grain, counting a company as covered if it reports **any** tag in
the family — so coverage here is a fraction of COMPANIES, never of rows. US-GAAP and IFRS tags are pooled, because a metric that exists only
for domestic filers is not a metric — it is a domestic metric.

The cut-off is a judgement, not a rule: a column is worth having when a clear majority
of companies populate it, and when a null genuinely means "not reported" rather than
"we failed to look properly". Sorted by measured coverage of the 7,276 companies that
reach Gold:

| Metric | Coverage | Statement | Tags coalesced (US-GAAP first, then IFRS) |
|---|---|---|---|
| `assets` | **99.6%** | BS | `Assets` |
| `liabilities` | **99.5%** | BS | `Liabilities`, then imputed (TODO 3.4d) |
| `net_income` | **97.7%** | IS | `NetIncomeLoss`, `ProfitLoss`, `NetIncomeLossAvailableToCommonStockholdersBasic`, `ProfitLossAttributableToOwnersOfParent` |
| `equity` | **97.4%** | BS | `StockholdersEquity`, `Equity`, `StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest`, `EquityAttributableToOwnersOfParent` |
| `financing_cash_flow` | **96.0%** | CF | `NetCashProvidedByUsedInFinancingActivities`, `CashFlowsFromUsedInFinancingActivities` |
| `operating_cash_flow` | **96.0%** | CF | `NetCashProvidedByUsedInOperatingActivities`, `CashFlowsFromUsedInOperatingActivities` |
| `cash` | **95.3%** | BS | `CashAndCashEquivalentsAtCarryingValue`, `CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents`, `CashAndCashEquivalents` |
| `retained_earnings` | **93.9%** | BS | `RetainedEarningsAccumulatedDeficit`, `RetainedEarnings` |
| `investing_cash_flow` | **89.6%** | CF | `NetCashProvidedByUsedInInvestingActivities`, `CashFlowsFromUsedInInvestingActivities` |
| `eps_basic` | **84.8%** | PS | `EarningsPerShareBasic`, `BasicEarningsLossPerShare` |
| `eps_diluted` | **84.0%** | PS | `EarningsPerShareDiluted`, `DilutedEarningsLossPerShare` |
| `current_assets` | **80.2%** | BS | `AssetsCurrent`, `CurrentAssets` |
| `current_liabilities` | **79.7%** | BS | `LiabilitiesCurrent`, `CurrentLiabilities` |
| `sga_expense` | **77.6%** | IS | `SellingGeneralAndAdministrativeExpense`, `GeneralAndAdministrativeExpense` |
| `revenue` | **76.5%** | IS | 7 tags — see below, this is the hard one |
| `pretax_income` | **76.0%** | IS | `IncomeLossFromContinuingOperationsBeforeIncomeTaxes…`, `ProfitLossBeforeTax`, + 1 |
| `operating_income` | **75.8%** | IS | `OperatingIncomeLoss`, `ProfitLossFromOperatingActivities` |
| `income_tax_expense` | **74.5%** | IS | `IncomeTaxExpenseBenefit`, `IncomeTaxExpenseContinuingOperations` |
| `shares_outstanding` | **74.1%** | SH | `CommonStockSharesOutstanding`, `NumberOfSharesOutstanding`, `CommonStockSharesIssued` |
| `depreciation_amort` | **73.5%** | CF | **8 tags** — see the note below |
| `shares_diluted_wavg` | **72.1%** | SH | `WeightedAverageNumberOfDilutedSharesOutstanding`, + 2 |
| `sbc_expense` | **71.1%** | CF | `ShareBasedCompensation`, `AdjustmentsForSharebasedPayments`, + 1 |
| `capex` | **69.7%** | CF | `PaymentsToAcquirePropertyPlantAndEquipment`, + 2 |
| `shares_basic_wavg` | **69.4%** | SH | `WeightedAverageNumberOfSharesOutstandingBasic` |
| `ppe_net` | **67.8%** | BS | `PropertyPlantAndEquipmentNet`, `PropertyPlantAndEquipment` |
| `operating_expenses` | **62.5%** | IS | `OperatingExpenses`, `CostsAndExpenses`, `OperatingExpense` |
| `gross_profit` | **53.9%** | IS | `GrossProfit`, then derived (TODO 3.4e) |
| `interest_expense` | **51.7%** | IS | `InterestExpenseNonoperating`, `InterestExpense`, `InterestExpenseDebt`, `FinanceCosts` |

BS = balance sheet (instant, `qtrs = 0`) · IS = income statement · CF = cash flow ·
PS = per share (native currency) · SH = share count (no currency).

Derived in Gold, from the columns above rather than from any tag:

| Derived | Coverage | Formula |
|---|---|---|
| `roa` | **97.1%** | `net_income / assets` where assets > 0 |
| `roe` | **83.0%** | `net_income / equity` where equity > 0 |
| `working_capital` | **79.1%** | `current_assets − current_liabilities` (can be negative) |
| `current_ratio` | **79.1%** | `current_assets / current_liabilities` |
| `net_margin` | **75.3%** | `net_income / revenue` where revenue > 0 |
| `yoy_revenue_growth` | **72.7%** | `revenue / lag(revenue) − 1` over `cik` by `period_end` |
| `free_cash_flow` | **68.6%** | `operating_cash_flow − capex` |
| `ebitda` | **65.5%** | two paths — see TODO 3.4e |
| `operating_margin` | **64.3%** | `operating_income / revenue` |
| `ebitda_margin` | **59.7%** | `ebitda / revenue` |
| `gross_margin` | **53.1%** | `gross_profit / revenue` |
| `effective_tax_rate` | **50.0%** | `income_tax_expense / pretax_income` where pretax > 0 |

Five things to notice before writing any code.

**The IFRS tags are not optional.** Adding them moves `net_income` from 86.4% to 97.7%,
`equity` from 85.1% to 97.4%, `operating_cash_flow` from 89.0% to 96.0%. There are 645
IFRS-filing companies here, and under a US-GAAP-only mapping nearly every one of them
is a row of nulls. Their vocabulary is genuinely different: `ProfitLoss` (98.4% of IFRS
filers), `Equity` (98.1%), `CashFlowsFromUsedInOperatingActivities` (95.3%).

**`revenue` is one of the worst-covered metrics, not the best.** This is
counterintuitive and it is the single most important measured fact in this document. No
single tag comes close: `RevenueFromContractWithCustomerExcludingAssessedTax` reaches
36.3% of annual filers and `Revenues` only 31.4%. It takes all seven tags coalesced to
reach 76.5%. Revenue is fragmented because ASC 606 replaced one concept with several,
and because banks, insurers and REITs report a top line that is not "revenue" at all.
**Do not** paper over this by defaulting revenue to zero; a null means "this company
does not report a line item that maps to revenue", which is different from zero and
must stay distinguishable.

**Tag-list WIDTH is the lever, not tag choice.** `depreciation_amort` is the clearest
case: the two obvious tags reach 55.9% of companies, because most filers tag D&A inside
the cash-flow reconciliation under a different name. Widening to eight tags lifts it to
**73.5%** — and that single change is what takes `ebitda` from 47.2% to 65.5%. When a
metric looks unusably sparse, check whether the tag list is too narrow before
concluding the data is not there.

**Three streams, not one.** Monetary facts are FX-converted; per-share values are not
(they carry `eps_uom`); share counts have no currency at all. Mixing them is the EPS
trap from TODO 2.5b. `PER_SHARE_TAGS` and `SHARE_COUNT_TAGS` exist for this reason.

**Some ratios are deliberately absent.** `debt_to_equity` needs a total-debt figure, and
`LongTermDebtNoncurrent` and friends reach only 28.3% — too sparse to be worth a
column. `inventory_turnover` needs `InventoryNet` at 41.2%, null for every service and
financial company by nature. Measured and declined:
`comprehensive_income` 65.0% · `accounts_payable` 56.1% · `cost_of_revenue` 52.4%
(kept internally only, to derive gross profit) · `accounts_receivable` 50.2% ·
`goodwill` 42.9% · `inventory` 41.2% · `intangibles` 37.3% ·
`rd_expense` 33.5% · `dividends_paid` 31.6% · `total_debt_lt` 28.3%.
Every one of them is still in `silver/financial_facts.parquet`.

#### Gold schemas, in full

Both schemas below were produced by running the Milestone 3 code in this document
against `data/bronze/` and printing `df.printSchema()` — they are the actual output,
not a sketch. Row counts are from the same run.

**`gold/dim_company.parquet` — 7,658 rows, one per CIK**

```
root
 |-- cik: integer (nullable = true)
 |-- ticker: string (nullable = true)
 |-- company_name: string (nullable = true)
 |-- sector: string (nullable = false)
 |-- sic: integer (nullable = true)
 |-- business_address: struct (nullable = false)
 |    |-- country: string (nullable = true)
 |    |-- state: string (nullable = true)
 |    |-- city: string (nullable = true)
 |    |-- zip: string (nullable = true)
 |-- countryinc: string (nullable = true)
 |-- filer_type: string (nullable = false)
 |-- company_sk: long (nullable = false)
```

| Column | Type | Null? | Meaning and the gotcha attached to it |
|---|---|---|---|
| `cik` | `integer` | no | SEC Central Index Key. **The business key** — join on this, not `ticker`. |
| `ticker` | `string` | **yes** | Primary listed symbol. Null for ~1,262 CIKs (16.8%) that are legitimately unlisted. Chosen deterministically (shortest, then alphabetical) because one CIK can carry many symbols. |
| `company_name` | `string` | no | Uppercased registrant name. Type 1: the **most recent** name, so Facebook-era filings read "META PLATFORMS". |
| `sector` | `string` | **no** | **SEC's own** coarse grouping (the Office column), joined in TODO 2.2b with the `"Office of "` prefix stripped: 14 buckets, largest 12.7%, so it works as a chart axis. Citable rather than merely defensible. Two values keep no prefix (`"Industrial Applications and Services"`, `"Multiple Offices"`) and two are compound (`"Finance or Crypto Assets"`). `"Unknown"` on null `sic` — never a silent catch-all. |
| `industry` | `string` | **no** | SEC's exact industry title, 444 distinct values (`"SERVICES-PREPACKAGED SOFTWARE"`). The fine level of the hierarchy: a **drill-down** attribute, never a `GROUP BY` default, because 444 legend entries is not a chart. `"Unknown"` on null `sic`. |
| `sic` | `integer` | yes | SEC Standard Industrial Classification. Null for 2.98% of filings. Your data uses 403 distinct codes and the published list covers all 403. |
| `business_address` | `struct` | no | Nested; access as `business_address.state`. The struct is non-null but every field inside can be null. |
| `countryinc` | `string` | yes | Country of incorporation. Descriptive only — **never** derive `filer_type` from it (BROOKFIELD BUSINESS CORP files a 20-F with a US address). |
| `filer_type` | `string` | no | `"FPI"` (20-F/40-F) or `"DOMESTIC"`. Derived from the filing **regime**, which is the reliable signal. |
| `company_sk` | `long` | no | Surrogate key from `monotonically_increasing_id()`. Unique but **not contiguous** — the high bits encode the partition index, so `max(company_sk)` ≫ row count. Not stable across recomputation, which is why the dimension is written to Parquet before anything joins to it. |

**`gold/fact_financials.parquet` — 32,227 rows across 7,276 CIKs, one per (cik, ddate)**

> **Which population these numbers describe**, because the document previously mixed
> two. The row count and the coverage table above are BOTH measured on the ANNUAL
> grain: `form_base` in (`10-K`, `20-F`, `40-F`, `10-KT`), the periods a company
> reports an annual figure for. That is 32,227 (cik, ddate) rows over 7,276 companies,
> and it matches the "7,276 companies that reach Gold" the coverage table is sorted by.
>
> Two things follow, and both have bitten this document:
> - **Coverage is per COMPANY, not per row.** A metric at 97.7% means 97.7% of the
>   7,276 companies report it at least once, not that 97.7% of the 32,227 rows carry
>   it. Dividing by the row count instead gives ~74% for `net_income` and every figure
>   in the table looks broken. Verified: per-company reproduces all 40 figures to
>   within 0.1pp; per-row is off by 22 points on average.
> - **`liabilities` 99.5% and `gross_profit` 53.9% are POST-transformation.** As filed
>   they are 89.2% and 40.2%; the imputation in TODO 3.4d and the derivation in
>   TODO 3.4e are what close the gap. Quote the as-filed number if you are describing
>   the source data and the post number if you are describing this table.
>
> If you drop the annual-form filter and keep every periodic form, the same build
> yields ~79,456 rows — which is roughly the figure an earlier draft of this document
> quoted beside the per-company coverage table. The two are not comparable. Pick one
> population per claim and say which.

```
root
 |-- cik: integer (nullable = true)
 |-- ddate: string (nullable = true)
 |-- filed: integer (nullable = true)
 |-- period_end: date (nullable = true)
 |-- fiscal_year: integer (nullable = true)
 |   -- 23 canonical monetary metrics (USD), in coverage order ---------------
 |-- assets: double (nullable = true)
 |-- liabilities: double (nullable = true)
 |-- liabilities_source: string (nullable = true)
 |-- net_income: double (nullable = true)
 |-- equity: double (nullable = true)
 |-- financing_cash_flow: double (nullable = true)
 |-- operating_cash_flow: double (nullable = true)
 |-- cash: double (nullable = true)
 |-- retained_earnings: double (nullable = true)
 |-- investing_cash_flow: double (nullable = true)
 |-- current_assets: double (nullable = true)
 |-- current_liabilities: double (nullable = true)
 |-- sga_expense: double (nullable = true)
 |-- revenue: double (nullable = true)
 |-- pretax_income: double (nullable = true)
 |-- operating_income: double (nullable = true)
 |-- income_tax_expense: double (nullable = true)
 |-- depreciation_amort: double (nullable = true)
 |-- sbc_expense: double (nullable = true)
 |-- capex: double (nullable = true)
 |-- ppe_net: double (nullable = true)
 |-- operating_expenses: double (nullable = true)
 |-- gross_profit: double (nullable = true)
 |-- interest_expense: double (nullable = true)
 |   -- 2 EPS measures, NATIVE currency (never FX-converted) ----------------
 |-- eps_basic: double (nullable = true)
 |-- eps_diluted: double (nullable = true)
 |-- eps_uom: string (nullable = true)
 |   -- 3 share counts (unitless) -------------------------------------------
 |-- shares_outstanding: double (nullable = true)
 |-- shares_diluted_wavg: double (nullable = true)
 |-- shares_basic_wavg: double (nullable = true)
 |   -- 12 derived ratios (TODO 3.4e / 3.5) ---------------------------------
 |-- ebitda: double (nullable = true)
 |-- roa: double (nullable = true)
 |-- roe: double (nullable = true)
 |-- working_capital: double (nullable = true)
 |-- current_ratio: double (nullable = true)
 |-- net_margin: double (nullable = true)
 |-- yoy_revenue_growth: double (nullable = true)
 |-- free_cash_flow: double (nullable = true)
 |-- operating_margin: double (nullable = true)
 |-- ebitda_margin: double (nullable = true)
 |-- gross_margin: double (nullable = true)
 |-- effective_tax_rate: double (nullable = true)
```

That is **46 columns**: 5 keys/dates + 23 monetary + `liabilities_source` + 2 EPS +
`eps_uom` + 3 share counts + 12 derived. `liab_and_equity` and `cost_of_revenue` are
in `METRIC_TAGS` but **not** here — they are carried only to impute `liabilities`
(TODO 3.4d) and derive `gross_profit` / `ebitda` (TODO 3.4e), then dropped.

Per-metric coverage for all 28 measures and all 12 ratios is in the measured table
above (§"Coverage"), which is the authoritative source — the notes below cover only the
columns whose *semantics* can mislead.

| Column | Type | Unit | Coverage | Notes |
|---|---|---|---|---|
| `cik` | `integer` | — | 100% | Join key to `dim_company`. |
| `ddate` | `string` | `yyyyMMdd` | 100% | **The period key.** Kept as the raw source string for traceability; use `period_end` for date arithmetic. |
| `revenue` | `double` | USD | **76.5%** | Coalesced over **7** tags. The worst-covered of the headline metrics — see the design note. Null ≠ zero. |
| `net_income` | `double` | USD | **97.7%** | 4 tags incl. IFRS `ProfitLoss`. Negative for loss-making companies, which is most of the tail. |
| `liabilities` | `double` | USD | **99.5%** | Instant. 90.3% as-filed; 2,198 rows imputed from L&SE − equity and 457 from assets − equity (TODO 3.4d). Check `liabilities_source` before treating it as reported. |
| `equity` | `double` | USD | **97.4%** | Instant, 4 tags. Can be **negative** (accumulated deficit exceeding paid-in capital). |
| `cash` | `double` | USD | **95.3%** | Instant, 3 tags. Some tags include restricted cash — they are not perfectly interchangeable. |
| `gross_profit` | `double` | USD | **53.9%** | As-filed `GrossProfit`, else derived `revenue − cost_of_revenue` (TODO 3.4e). `cost_of_revenue` itself is not an output column. |
| `shares_outstanding` | `double` | shares | **74.1%** | **Instant** (`qtrs = 0`), unlike the two weighted-average counts which are flows (`qtrs = 4`). Not additive across companies. |
| `period_end` | `date` | — | 100% | `ddate` parsed. **Order and window on this**, not `fiscal_year`. |
| `filed` | `integer` | `yyyyMMdd` | 100% | MAX over the metrics that resolved for this period — when it was last restated. Milestone 5 needs it as the effective date for the SCD2 point-in-time join. |
| `fiscal_year` | `integer` | — | 100% | Calendar year of `period_end` — a convenience label, **not** the filer's `fy`, which is unreliable (ePlus filed a year ending 2025-03-31 as `fy = 2024`). |
| `eps_diluted` | `double` | **native currency** | **84.5%** | 2 tags. **Not FX-converted** — see `eps_uom`. |
| `eps_basic` | `double` | **native currency** | **84.8%** | 2 tags. **Not FX-converted** — shares `eps_uom` with `eps_diluted`. |
| `eps_uom` | `string` | — | with EPS | The currency `eps_diluted` is quoted in. Of 20,723 resolved rows: USD 19,085, CNY 439, CAD 266, EUR 234, HKD 89, SGD 80, … **Filter on this before averaging EPS.** |
| `liabilities_source` | `string` | — | with liabilities | `AS_FILED` (18,317 rows), `IMPUTED_LSE_MINUS_EQUITY` (2,198), `IMPUTED_ASSETS_MINUS_EQUITY` (457), null where liabilities is null. |
| `net_margin` | `double` | ratio | where revenue > 0 | `net_income / revenue`. Guarded: null rather than Infinity when revenue is 0 or null. |
| `yoy_revenue_growth` | `double` | ratio | 2nd+ year | `revenue / lag(revenue) - 1` over the company's own history ordered by `period_end`. Null in a company's first observed year. |

> **Why `fx_rate_quality` is NOT a column here.** Silver carries it per fact (TODO 2.6),
> and it matters — a `MONTHLY_AVG` figure is not a spot rate. But this table's grain is
> one row per *company-period*, and a single row's 23 monetary metrics can be converted
> from different tiers: instants at `DAILY_SPOT`, flows at `DAILY_AVG`, a pegged
> currency at `PEGGED`. There is no honest single value for the row, and collapsing it
> to one would be the kind of silent lie this document is written to avoid.
> `fact_metric_long` (TODO 5.6) has the right grain for it — one row per metric — so the
> provenance question is answered there. If you need it in the wide table, carry
> `F.collect_set("fx_rate_quality")` as an array rather than picking one.

Three properties of this schema worth stating explicitly, because they are what make
it safe to hand to an analyst:

1. **Every metric column is nullable, and null means "not reported".** It never means
   zero. `SUM(revenue)` over a sector is a sum over the ~76.5% that report it — which
   is the honest answer, but you must say so when you quote it.
2. **All monetary columns are USD and mutually comparable.** Silver did the FX work,
   so there is no currency column on the monetary side to forget to filter on. The one
   exception is deliberate and signposted: `eps_diluted` carries `eps_uom`.
3. **`cik` + `ddate` is a true primary key.** That is asserted in the self-checks
   below, and it is the property that makes `SUM()` and `GROUP BY` safe without a
   single predicate from the analyst.

```python
filings_silver = spark.read.parquet("data/silver/filings_clean.parquet")
facts_silver   = spark.read.parquet("data/silver/financial_facts.parquet")
facts_pershare = spark.read.parquet("data/silver/per_share_facts.parquet")

# TODO 3.1: Build `dim_company` — firmographics, one row per CIK, with a distributed
# surrogate key.
#
# READ FIRST: notes/clean-data-w-pyspark ch.II -> "Partitioning and Lazy
#   Processing" -> "`monotonically_increasing_id()`" (why it is unique but
#   NOT dense), and ch.II -> "Window Functions" -> "Ranking with
#   `row_number()`".
#
# A CIK appears once per filing, so across 7 quarters each company arrives ~6 times
# (max 15). Those rows are NOT identical: companies rename themselves and get
# reclassified. Measure it before you dedupe:
#     filings_silver.groupBy("cik").agg(
#         F.countDistinct("company_name").alias("names"),
#         F.countDistinct("sic").alias("sics")
#     ).filter("names > 1 OR sics > 1").count()
# Measured: **499** CIKs change at least one of the two — 377 report more than one
# `company_name` and 179 more than one `sic`. Every one of those 179 also changes
# `industry` (it is 1:1 with `sic`), and **158** cross a SEC `sector` boundary, so the
# whole hierarchy moves with them.
#
# These are real reclassifications with a DIRECTION, not noise. 157 companies' FIRST
# and LAST filing sit in different sectors:
#     FORWARD INDUSTRIES      3089 Industrial Applications -> 6199 Finance or Crypto Assets
#     ENZO BIOCHEM            8071 Industrial Applications -> 2836 Life Sciences
#     SUNATION ENERGY         3661 Manufacturing           -> 1700 Real Estate & Construction
#     PERSPECTIVE THERAPEUTICS 3841 Industrial Applications -> 2834 Life Sciences
# Forward Industries is the one to look at: a plastics-products filer that re-registers
# under a crypto-adjacent code. That is a business pivot, and a warehouse that reports
# it as "always been Finance" is lying about the company's history.
#
# NOTE this is also where your sector CHOICE shows up in the numbers. Under the
# hand-rolled ranges from TODO 2.2, Blink Charging's 3790 -> 3690 move crossed from
# "Manufacturing & Industrials" to "Technology" and looked like a reclassification.
# Under SEC's grouping both codes are plain "Manufacturing", so it is an industry
# change and nothing more. Same data, different sector definition, different answer to
# "how many companies were reclassified" — which is exactly why TODO 2.2b prefers the
# definition you can cite over the one you invented.
#
# `.dropDuplicates(["cik"])` keeps an arbitrary one of those rows, so every sector
# rollup depends on which row happened to survive and re-running can move companies
# between sectors. Because the change has a direction, "pick any row" and "pick the
# latest row" are not just differently-arbitrary — one is wrong. Rank by `filed`
# descending and keep rank 1: a Type 1 slowly-changing dimension, current state only.
#
# What this does NOT fix: a 2025 fact row now joins to a dimension that calls Forward
# Industries a Finance filer, so historical facts inherit present-day labels. That is the
# accepted trade-off of Type 1. If you need a sector rollup correct AS OF each filing
# you need Type 2 with valid_from/valid_to — out of scope, but this is the moment a
# reviewer asks, so know the answer.
w_company = Window.______("cik").______(F.col("filed").______(), F.col("adsh"))

dim_company = (
    filings_silver
    .select("cik", "ticker", "company_name", "sic", "sector", "industry",
            "business_address",
            "countryinc", "form_base", "filed", "adsh")
    .withColumn("_rn", F.______().over(w_company))
    .filter(F.col("_rn") == ______)
    # `filer_type` from `form`, NOT from countryba/countryinc. Measured: BROOKFIELD
    # BUSINESS CORP files a 20-F with `countryba = US`, and CLOOPEN GROUP HOLDING has
    # a null country. The filing REGIME is the reliable signal; the address is not.
    # Keep `countryinc` as a separate descriptive column — it is genuinely useful
    # firmographic data — but never derive the regime from it.
    .withColumn(
        "filer_type",
        F.when(F.col("form_base").______(["20-F", "40-F"]), F.lit("FPI"))
         .______(F.lit("DOMESTIC"))
    )
    .drop("_rn", "filed", "adsh", "form_base")
    .withColumn("company_sk", F.______())
)

# TODO 3.2: Practice incremental surrogate-key offsetting.
# Suppose a new batch of companies arrives (`new_companies_df`). Find the maximum
# `company_sk` and assign IDs starting at `previous_max_id + 1`.
# READ FIRST: notes/clean-data-w-pyspark ch.II -> "Partitioning and Lazy
#   Processing" -> "Adding IDs — the problem" and "Practical notes".
#
previous_max_id = dim_company.select("company_sk").rdd.______()[0]
# Example offset formula: F.monotonically_increasing_id() + previous_max_id + 1
#
# Two things to notice about monotonically_increasing_id():
#   - it guarantees increasing, not contiguous. The value encodes the partition index
#     in its high bits, so on a multi-partition DataFrame max(company_sk) is far
#     larger than the row count. Print both and compare.
#   - it is NOT stable across recomputation. If `dim_company` is re-evaluated rather
#     than read back from disk, the keys can differ — which is why you write the
#     dimension to Parquet before anything joins to it.

# TODO 3.3: Declare the metric map. This is the heart of the simplification: it is the
# only place a US-GAAP or IFRS tag name appears, and the order within each list IS the
# precedence order.
#
# READ FIRST: notes/pyspark-101 ch.II -> "Working with Structs" -> "Maps"
#   and "Building complex columns" (F.create_map + F.element_at, which is
#   how a tag resolves to a metric).
#
# Precedence rule, applied inside each family: the most SPECIFIC standard tag first,
# then the broader one, then the IFRS equivalent, then legacy spellings. Where two
# tags can legitimately coexist and MEAN different things, the narrower one must not
# win by accident — which is the Rexford case below.
METRIC_TAGS = {
    "revenue": [
        "Revenues",
        "RevenueFromContractWithCustomerExcludingAssessedTax",
        "RevenueFromContractWithCustomerIncludingAssessedTax",
        "Revenue",                            # IFRS
        "RevenueFromContractsWithCustomers",  # IFRS
        "SalesRevenueNet",                    # pre-ASC-606 legacy
        "SalesRevenueGoodsNet",
    ],
    "net_income": [
        "NetIncomeLoss",
        "ProfitLoss",                                      # IFRS
        "NetIncomeLossAvailableToCommonStockholdersBasic",
        "ProfitLossAttributableToOwnersOfParent",           # IFRS
    ],
    "operating_income": ["OperatingIncomeLoss", "ProfitLossFromOperatingActivities"],
    "assets":      ["Assets"],
    "liabilities": ["Liabilities"],
    # Carried ONLY to impute `liabilities` in TODO 3.4d, then dropped from the output.
    # `EquityAndLiabilities` is the IFRS name for the combined subtotal, so it belongs
    # here and NOT in the `liabilities` family — conflating the two would make a
    # company's total liabilities equal its total assets.
    "liab_and_equity": ["LiabilitiesAndStockholdersEquity", "EquityAndLiabilities"],
    "equity": [
        "StockholdersEquity",
        "Equity",                                                            # IFRS
        "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest",
        "EquityAttributableToOwnersOfParent",                                # IFRS
    ],
    "cash": [
        "CashAndCashEquivalentsAtCarryingValue",
        "CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents",
        "CashAndCashEquivalents",                                            # IFRS
    ],
    "operating_cash_flow": [
        "NetCashProvidedByUsedInOperatingActivities",
        "CashFlowsFromUsedInOperatingActivities",                            # IFRS
    ],
    # ---- cash flow statement, completed (TIER 1) ----
    "financing_cash_flow": [
        "NetCashProvidedByUsedInFinancingActivities",
        "CashFlowsFromUsedInFinancingActivities",                            # IFRS
    ],
    "investing_cash_flow": [
        "NetCashProvidedByUsedInInvestingActivities",
        "CashFlowsFromUsedInInvestingActivities",                            # IFRS
    ],
    # ---- balance sheet, liquidity (TIER 1) ----
    "current_assets":      ["AssetsCurrent", "CurrentAssets"],               # IFRS 2nd
    "current_liabilities": ["LiabilitiesCurrent", "CurrentLiabilities"],     # IFRS 2nd
    "retained_earnings":   ["RetainedEarningsAccumulatedDeficit", "RetainedEarnings"],
    # ---- income statement (TIER 1 + 2) ----
    "sga_expense": [
        "SellingGeneralAndAdministrativeExpense",
        "GeneralAndAdministrativeExpense",
    ],
    "pretax_income": [
        "IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest",
        "ProfitLossBeforeTax",                                               # IFRS
        "IncomeLossFromContinuingOperationsBeforeIncomeTaxesMinorityInterestAndIncomeLossFromEquityMethodInvestments",
    ],
    "income_tax_expense": [
        "IncomeTaxExpenseBenefit",
        "IncomeTaxExpenseContinuingOperations",                              # IFRS
    ],
    "operating_expenses": ["OperatingExpenses", "CostsAndExpenses", "OperatingExpense"],
    # `cost_of_revenue` is carried to DERIVE `gross_profit`, not as an output column
    # (52.4% alone). See TODO 3.4e.
    "cost_of_revenue": [
        "CostOfGoodsAndServicesSold",
        "CostOfRevenue",
        "CostOfSales",                                                       # IFRS
        "CostOfGoodsAndServiceExcludingDepreciationDepletionAndAmortization",
    ],
    "gross_profit": ["GrossProfit"],
    # ---- cash flow detail (TIER 2) ----
    "capex": [
        "PaymentsToAcquirePropertyPlantAndEquipment",
        "PurchaseOfPropertyPlantAndEquipmentClassifiedAsInvestingActivities", # IFRS
        "PaymentsToAcquireProductiveAssets",
    ],
    "sbc_expense": [
        "ShareBasedCompensation",
        "AdjustmentsForSharebasedPayments",                                  # IFRS
        "IncreaseDecreaseThroughSharebasedPaymentTransactions",              # IFRS
    ],
    # D&A needs a WIDE tag list. The obvious two tags reach only 55.9% of companies
    # because most filers tag it inside the cash-flow reconciliation under a different
    # name. Widening to these eight lifts it to 73.4%, which is what makes EBITDA
    # viable at all — see TODO 3.4e.
    "depreciation_amort": [
        "DepreciationDepletionAndAmortization",
        "DepreciationAndAmortization",
        "Depreciation",
        "DepreciationNonproduction",
        "DepreciationAmortisationAndImpairmentLossReversalOfImpairmentLossRecognisedInProfitOrLoss",   # IFRS
        "AdjustmentsForDepreciationAndAmortisationExpense",                  # IFRS
        "DepreciationAndAmortisationExpense",                                # IFRS
        "AdjustmentsForDepreciationAmortisationAndImpairmentLossReversalOfImpairmentLossRecognisedInProfitOrLoss",
    ],
    "interest_expense": [
        "InterestExpenseNonoperating",
        "InterestExpense",
        "InterestExpenseDebt",
        "FinanceCosts",                                                      # IFRS
    ],
    # ---- balance sheet detail (TIER 2) ----
    "ppe_net": ["PropertyPlantAndEquipmentNet", "PropertyPlantAndEquipment"],
}
PER_SHARE_TAGS = {
    "eps_diluted": ["EarningsPerShareDiluted", "DilutedEarningsLossPerShare"],
    "eps_basic":   ["EarningsPerShareBasic", "BasicEarningsLossPerShare"],
}

# Share COUNTS are a third stream again: `uom == "shares"`, so they fail both
# IS_CURRENCY and the perShare registry. They are never FX-converted (a share count
# has no currency) and they are what lets an analyst verify EPS arithmetically or
# compute market cap against a price feed.
SHARE_COUNT_TAGS = {
    "shares_diluted_wavg": [
        "WeightedAverageNumberOfDilutedSharesOutstanding",
        "AdjustedWeightedAverageShares",                                     # IFRS
        "WeightedAverageShares",
    ],
    "shares_basic_wavg": [
        "WeightedAverageNumberOfSharesOutstandingBasic",
        "WeightedAverageShares",                                             # IFRS
    ],
    "shares_outstanding": [
        "CommonStockSharesOutstanding",
        "NumberOfSharesOutstanding",                                         # IFRS
        "CommonStockSharesIssued",
    ],
}

# !!! THIS REGISTRY CONTAINS A COLLISION, AND IT IS A HARD CRASH !!!
#
# `WeightedAverageShares` is listed under BOTH `shares_diluted_wavg` and
# `shares_basic_wavg` above. Look again — it is there twice, once marked IFRS.
# TODO 3.4c-bis builds a tag->metric lookup with `F.create_map()`, and a map literal
# with a repeated key does not pick a winner, it REFUSES:
#     SparkRuntimeException: [DUPLICATED_MAP_KEY] Duplicate map key
#     WeightedAverageShares was found, please check the input data.
#
# Spark offers you `spark.sql.mapKeyDedupPolicy=LAST_WIN` in the error text. Do not
# take it. That setting silences the symptom and makes the resolution depend on dict
# iteration order — the number you get would then be a property of how you happened
# to type this literal.
#
# This is a genuine ambiguity in the source taxonomies, not a typo: IFRS filers use
# `WeightedAverageShares` for the basic count, while some US filers use it for the
# diluted one. `uom` cannot disambiguate (both are "shares") and neither can `qtrs`
# (both are flows). So it is a JUDGEMENT, and the registry is where you declare it.
#
# Assert it FIRST. The same assert exists for `PER_SHARE_TAGS` in TODO 3.4c and it is
# the reason that collision was caught in review rather than in production.
SHARE_ALL_RAW = [t for tags in SHARE_COUNT_TAGS.values() for t in tags]
_collisions = {t for t in SHARE_ALL_RAW if SHARE_ALL_RAW.______(t) > 1}   # .count(t)
print("tags claimed by two share-count families:", sorted(_collisions))
#   -> ['WeightedAverageShares']

# Resolve it by DECLARED ORDER: the first family in `SHARE_COUNT_TAGS` that claims a
# tag keeps it. Here that gives `WeightedAverageShares` to `shares_diluted_wavg`,
# which is the conservative choice — diluted is the denominator almost every analyst
# wants, and a basic count mislabelled as diluted understates dilution rather than
# inventing it. Write the dedup explicitly so the decision is in the code, not in
# whichever Spark config happens to be set.
_seen, _pairs = set(), []
for _m, _tags in SHARE_COUNT_TAGS.items():
    for _t in _tags:
        if _t not in _seen:
            _seen.______(_t)                    # add
            _pairs.append((_t, _m))
SHARE_ALL = [_t for _t, _ in _pairs]
assert len(SHARE_ALL) == len(set(SHARE_ALL)), "dedup failed"
# 8 declared tag strings -> 7 unique. Use `_pairs` to build the map in TODO 3.4c-bis.

# `qtrs` tells you whether a metric is an INSTANT or a FLOW, and the two cannot share
# a row-selection rule. Declare it rather than inferring it:
INSTANT_METRICS = ["assets", "liabilities", "liab_and_equity", "equity", "cash",
                   "current_assets", "current_liabilities", "retained_earnings",
                   "ppe_net"]                                            # qtrs == 0
FLOW_METRICS    = ["revenue", "net_income", "operating_income",
                   "operating_cash_flow", "financing_cash_flow",
                   "investing_cash_flow", "sga_expense", "pretax_income",
                   "income_tax_expense", "operating_expenses",
                   "cost_of_revenue", "gross_profit", "capex",
                   "sbc_expense", "depreciation_amort",
                   "interest_expense"]                                  # qtrs == 4 (annual)

# TODO 3.4: Build `fact_financials` — the wide table.
#
# READ FIRST: notes/clean-data-w-pyspark ch.II -> "Window Functions" -> "The
#   gap a window fills" and "Ranking with `row_number()`", then
#   notes/pyspark-101 ch.III -> "Pivoting aggregations" for
#   .groupBy().pivot().agg() and why an explicit value list matters.
#
# THE CENTRAL PROBLEM, and why a plain groupBy/pivot is wrong. Look at one real
# filing first (Apple's FY2025 10-K, adsh 0000320193-25-000079, consolidated rows):
#
#   tag                                                  ddate     qtrs  value
#   Assets                                               20240930  0     3.64980e11
#   Assets                                               20250930  0     3.59241e11
#   Liabilities                                          20240930  0     3.08030e11
#   Liabilities                                          20250930  0     2.85508e11
#   NetIncomeLoss                                        20230930  4     9.69950e10
#   NetIncomeLoss                                        20240930  4     9.37360e10
#   NetIncomeLoss                                        20250930  4     1.12010e11
#   RevenueFromContractWithCustomerExcludingAssessedTax  20230930  4     3.83285e11
#   RevenueFromContractWithCustomerExcludingAssessedTax  20240930  4     3.91035e11
#   RevenueFromContractWithCustomerExcludingAssessedTax  20250930  4     4.16161e11
#   StockholdersEquity                                   20220930  0     5.06720e10
#   StockholdersEquity                                   20230930  0     6.21460e10
#   StockholdersEquity                                   20240930  0     5.69500e10
#   StockholdersEquity                                   20250930  0     7.37330e10
#
# Read that carefully, because four separate traps are visible in fourteen rows:
#   1. ONE filing contains FOUR fiscal years. A 10-K restates prior years for
#      comparison. `MAX(value) GROUP BY cik` returns Apple's best year ever, not its
#      latest — and for any company whose revenue FELL, an older year wins silently.
#   2. `fy` = 2025 on every row, including the 2022 equity figure. **`fy` identifies
#      the FILING, not the period a row measures.** It is not even a reliable label
#      for the filing's own year: ePlus filed a year ending 2025-03-31 as `fy = 2024`.
#      Any GROUP BY on `fy` mixes periods ending up to twelve months apart. **Use
#      `ddate`.** Use `fp` only to separate annual from quarterly.
#   3. Instants go back further than flows (equity to 2022, revenue only to 2023), so
#      the set of available periods differs BY METRIC. A single period filter applied
#      across all 28 measures is wrong for some of them.
#   4. Apple has NO `Revenues` row. Only the ASC 606 tag. Coalesce or get null.
#
# So the grain is (cik, ddate, period_type) — NOT (adsh, ...). Partitioning by `adsh`
# fixes the comparative-years problem inside one filing and hands it straight back,
# because 7 quarters span two annual cycles: 78% of companies with an annual report
# here have filed more than one, covering two different fiscal years. Rank per filing
# and both years survive to the GROUP BY, where MAX picks the older one again.
#
# WITHIN a (cik, ddate, metric) cell there can still be several candidate rows: the
# original filing and its amendment, and two different tags from the same family. Rank
# them, do not aggregate them:
#     1. accounting_std  — standard taxonomy beats a filer extension
#     2. tag precedence  — the declared order in METRIC_TAGS
#     3. filed DESC      — restatement beats original
#
# Why standard-beats-extension comes FIRST: of the filings with a consolidated annual
# revenue row, 4,967 use `Revenues`, 881 use `Revenue` (the IFRS spelling), and 8 carry
# BOTH. In every one of those 8 the second tag is a CUSTOM filer extension, not IFRS —
# and in 3 of them the two values DISAGREE, with the extension reporting a smaller
# subtotal (0001731122-25-000185 FY2024: `Revenues` 6,886,665 vs `Revenue` 5,882,597).
# So the discriminator is standard-taxonomy-beats-extension, not US-GAAP-beats-IFRS.
# Do NOT drop CUSTOM rows: some filers tag revenue only with an extension, so ranking
# it last keeps the company while still preferring a standard tag where one exists.
#
# Why tag precedence must be DECLARED rather than resolved by MAX: the tags in a family
# are not synonyms competing to describe one number — they can coexist measuring
# different things. 806 of the 24,310 annual-revenue (filing, period) groups carry two
# or more revenue tags and 670 of those DISAGREE; 248 disagree by more than 2x. Rexford
# Industrial's FY2025 10-K reports `Revenues` = $1.003B (total rental income) alongside
# `RevenueFromContractWithCustomerExcludingAssessedTax` = $589K (a narrow contract
# subset) — a 1,703x spread. MAX gets that one right by accident. Nothing in MAX knows
# which tag is the top-line total.
#
# Currency is already handled: Silver put everything on a USD footing, so unlike the
# long-table design you are NOT ranking across mixed currencies here. (In Bronze the
# largest apparent revenue "disagreement" in the dataset is 25,121x — adsh
# 0001104659-26-052266 — and it is VND against USD. Both figures correct as filed;
# only the comparison was wrong. That class of bug is gone by construction.)

ALL_TAGS = [t for tags in METRIC_TAGS.values() for t in tags]

# Map tag -> metric name, and tag -> its rank within the family, as Spark map literals
# so the whole thing stays one pass with no Python-side lookup.
tag_to_metric = F.create_map(*[
    x for metric, tags in METRIC_TAGS.items() for t in tags
    for x in (F.lit(t), F.lit(metric))
])
tag_to_rank = F.create_map(*[
    x for tags in METRIC_TAGS.values() for i, t in enumerate(tags)
    for x in (F.lit(t), F.lit(i))
])

candidates = (
    facts_silver
    .filter(F.col("tag").______(ALL_TAGS))
    .filter(F.col("uom") == "USD")        # tier-3 unconverted rows must not rank
    .join(F.______(filings_silver.select("adsh", "cik", "fp", "filed", "is_amendment")),
          on="adsh", how="inner")
    .withColumn("metric", F.element_at(tag_to_metric, F.col("tag")))
    .withColumn("tag_rank", F.element_at(tag_to_rank, F.col("tag")))
    # period_type: the instant/flow distinction, from `qtrs`. Annual only here; add
    # qtrs == 1 the same way if you want quarters.
    .withColumn(
        "period_type",
        F.when(F.col("qtrs") == 0, F.lit("INSTANT"))
         .when(F.col("qtrs") == 4, F.lit("FY"))
    )
    .filter(F.col("period_type").______())
    # An INSTANT metric must come from a qtrs==0 row and a FLOW metric from qtrs==4.
    # Without this guard a stray mismatched row can win its cell.
    .filter(
        (F.col("metric").isin(*INSTANT_METRICS) & (F.col("period_type") == "INSTANT")) |
        (F.col("metric").isin(*FLOW_METRICS)    & (F.col("period_type") == "FY"))
    )
)

# TIER 1 OF THE FX RULE IS ENFORCED HERE, not in Silver. TODO 2.6 states the
# principle — an audited USD figure from the filer beats anything computed — but
# Silver cannot act on it, because it processes rows independently and does not know
# another row exists for the same fact. This window does know, so this is where the
# preference is expressed.
#
# Alibaba reports the same (adsh, tag, ddate, qtrs) in BOTH CNY and USD, its own
# translation. After TODO 2.6d both rows carry uom == "USD": one AS_FILED, one
# FX_DERIVED at this project's rate. Without a `value_source` term in the ORDER BY the
# tie between them is broken arbitrarily, so the leaderboard silently alternates
# between the filer's audited number and a computed estimate across runs.
#
# Rank AS_FILED first, ahead of everything else — provenance outranks taxonomy.
w_cell = Window.______(["cik", "ddate", "metric"]).______(
    F.when(F.col("value_source") == "AS_FILED", 1).otherwise(2),   # audited beats derived
    F.when(F.col("accounting_std") == "US-GAAP", 1)
     .when(F.col("accounting_std") == "IFRS", 2)
     .otherwise(3),                       # CUSTOM last, never dropped
    F.col("tag_rank").______(),           # declared precedence within the family
    F.col("filed").______()               # restatement beats original
)

resolved = (
    candidates
    .withColumn("_rn", F.______().over(w_cell))
    .filter(F.col("_rn") == ______)
)

# Now pivot long -> wide. `.pivot()` with an explicit value list is both faster (no
# extra pass to discover the values) and safer (a tag you did not declare cannot
# silently create a column).
METRIC_NAMES = list(METRIC_TAGS.keys())

# A NOTE ON THIS GROUPING, because it is a free optimisation you should understand
# before you write it. `resolved` is ALREADY one row per (cik, ddate, metric) — the
# window above guaranteed it. So `period_type` and `filed` are not needed to make the
# grain unique; they are passengers, and each one SPLITS the output.
#
# Measured: grouping by all four gives 137,583 rows where the true grain gives
# 78,749 — a 1.75x inflation, because 39,684 (cik, ddate) groups draw metrics from
# more than one filing date. TODO 3.4b then spends a second shuffle collapsing them
# back down.
#
# STALE SCOPE: those three counts were measured BEFORE the annual-form filter above,
# i.e. over all periodic forms including 10-Q. On the annual grain the table lands at
# 32,227 rows, and 9,930 of the 33,909 (cik, ddate) groups draw metrics from more than
# one filing — so the passenger-column split is real but smaller than 1.75x. The
# argument is unchanged: `period_type` and `filed` are passengers, and each one splits
# the output for nothing.
#
# It is NOT a correctness bug — the `F.max` collapse in 3.4b was verified to agree
# with the clean grain on every row of net_income, operating_income, equity, revenue
# and operating_cash_flow. It is a wasted wide shuffle of mostly-null rows.
#
# Keep it as written if you want to SEE the fold in 3.4b happen; that is the
# pedagogical reason it is here. If you would rather have the one-pass version, group
# by ("cik", "ddate") only, aggregate `filed` as a MAX alongside the pivot, and 3.4b
# becomes unnecessary. Either way, know which one you chose and why.
fact_wide = (
    resolved
    .groupBy("cik", "ddate", "period_type", "filed")
    .______("metric", METRIC_NAMES)
    .agg(
        F.______(F.col("value")),              # exactly one row per cell by now
    )
)

# TODO 3.4b: fold INSTANT and FY rows into ONE row per (cik, ddate).
#
# READ FIRST: notes/pyspark-101 ch.III -> "Pivoting aggregations" (the
#   groupBy/agg half), and notes/clean-data-w-pyspark ch.II -> "DataFrame
#   Column Operations" -> "Where operations live — three homes" for the
#   aggregate functions.
#
# A balance sheet and an income statement for the same fiscal year end arrive as two
# rows — period_type INSTANT and FY — because they come from different `qtrs`. An
# analyst wants them side by side. Group once more and take the non-null value from
# whichever row has it. This is safe because the two sets are disjoint by construction
# (the guard in `candidates` enforces it).
# Carry `filed` through as a MAX. Two reasons, and the second is the one that bites
# later: it records when this company-period was last restated, and Milestone 5 needs
# it as the effective date for the point-in-time join against the SCD2 dimension.
# Without it, a fact cannot be matched to the company version that was live when the
# number was filed — and the only alternative, `period_end`, is wrong, because a
# period ends months before the filing that reports it.
fact_financials = (
    fact_wide
    .groupBy("cik", "ddate")
    .agg(*([F.______(F.col(m)).alias(m) for m in METRIC_NAMES]
           + [F.max("filed").alias("filed")]))
    .withColumn("period_end", F.to_date(F.col("ddate"), "yyyyMMdd"))
    .withColumn("filed_d", F.to_date(F.col("filed").cast("string"), "yyyyMMdd"))
    .withColumn("fiscal_year", F.______(F.col("period_end")))
)

# TODO 3.4c: attach EPS from the per-share stream. EPS looks monetary in `num.txt`
# (its `uom` is a bare currency code), so it is `tag.txt`'s `datatype` that keeps it
# out of FX — see TODO 2.5b. It stays in its NATIVE currency, and `eps_uom` carries
# that currency so nobody averages a CNY EPS into a USD mean. Measured on the resolved
# output with the deterministic tie-break below: ~6,110 companies, ~20,690
# (cik, ddate) rows — 19,046 USD, then CNY 448, CAD 272, EUR 234, HKD 93, SGD 81, ...
# Sanity-check Apple: FY2025 diluted EPS = 7.46.
# READ FIRST: notes/clean-data-w-pyspark ch.II -> "Window Functions" ->
#   "Ranking with `row_number()`" — specifically the line "Add tie-breakers
#   until the ordering is total". That IS the fix for the 717 multi-currency
#   cells below.
#
PER_SHARE_ALL = [t for tags in PER_SHARE_TAGS.values() for t in tags]
ps_tag_to_metric = F.create_map(*[
    x for m, tags in PER_SHARE_TAGS.items() for t in tags for x in (F.lit(t), F.lit(m))
])
# The EPS families ARE disjoint — unlike SHARE_COUNT_TAGS, which collides on
# `WeightedAverageShares` (see TODO 3.3). Assert it anyway: a tag mapped to two
# metrics silently loses one of them to whichever `create_map` entry wins.
assert len(PER_SHARE_ALL) == len(set(PER_SHARE_ALL)), "a tag maps to two EPS metrics"

# !!! THE TIE-BREAK HERE DECIDES WHETHER YOUR PRIMARY KEY HOLDS !!!
#
# 717 (cik, ddate, metric) cells carry MORE THAN ONE CURRENCY. That is not two
# companies or two filings — it is ONE filer reporting the same EPS metric twice, in
# its functional currency and again in a USD convenience translation (common among the
# China/Singapore/Israel small caps in this dataset).
#
# Now look at what the ranking below has to work with on those rows: same `adsh`, so
# same `accounting_std`, same `filed`. Every ordering term TIES. `row_number()` still
# returns 1 for exactly one row, but WHICH row is an artifact of partitioning — it can
# change between runs on the same input.
#
# The damage is not just nondeterminism. `.groupBy("cik", "ddate", per_share_uom)`
# puts a RESOLVED ATTRIBUTE in the grain: if eps_basic resolves to CNY while
# eps_diluted resolves to USD, that (cik, ddate) emits TWO rows, the left join below
# fans out, and the primary-key assert at the end of Milestone 3 fails. Measured
# as-written: 27 such fan-outs.
#
# Two things to fix, and the second is the subtle one:
#   1. Add a FINAL, TOTAL tie-break so the pick is reproducible. `per_share_uom` is
#      already on the row and sorts deterministically.
#   2. Group by the GRAIN ONLY and carry the currency out as an AGGREGATE, so it can
#      never split a row.
#
# ---- WHAT NOT TO DO --------------------------------------------------------
# Do NOT rank USD first. It looks appealing — "prefer the audited
# USD figure" is the rule TODO 2.6 uses for monetary facts — but here it DISCARDS the
# filer's native-currency EPS, which is the one thing `eps_uom` exists to preserve.
# Measured, it halves the CNY population (439 -> 260) and pushes the currency mix
# away from the as-filed truth. Per-share values are not monetary totals; the whole
# point of TODO 2.5b was to stop treating them as such.
eps_resolved = (
    facts_pershare                       # the unconverted stream from TODO 2.5b
    .filter(F.col("tag").isin(*PER_SHARE_ALL))
    .filter(F.col("qtrs") == 4)
    .join(F.broadcast(filings_silver.select("adsh", "cik", "filed")), on="adsh", how="inner")
    .withColumn("metric", F.element_at(ps_tag_to_metric, F.col("tag")))
    .withColumn("_rn", F.row_number().over(
        Window.partitionBy("cik", "ddate", "metric").orderBy(
            F.when(F.col("accounting_std") == "US-GAAP", 1)
             .when(F.col("accounting_std") == "IFRS", 2).otherwise(3),
            F.col("filed").desc(),
            F.col("______"))))        # the total tie-break — which column?
    .filter(F.col("_rn") == 1)
    # Grain ONLY. The currency rides along as an aggregate, not as a grouping key.
    .groupBy("cik", "ddate")
    .pivot("metric", list(PER_SHARE_TAGS.keys()))
    .agg(F.first("value"), F.______("per_share_uom"))      # first
)
# `.agg()` with two expressions after a `.pivot()` names the columns
# `<metric>_first(value)` and `<metric>_first(per_share_uom)`. Rename them: the value
# columns back to the bare metric name, and ONE of the currency columns to `eps_uom`
# (they agree by construction now that the grain is clean — assert it if you want the
# belt and braces). Drop the other.

fact_financials = fact_financials.join(eps_resolved, on=["cik", "ddate"], how="left")

# TODO 3.4c-bis: share counts, same pattern, from the third Silver stream. These are
# NOT monetary, so no `uom` column is needed — a share is a share.
# READ FIRST: notes/clean-data-w-pyspark ch.II -> "Window Functions" ->
#   "Ranking with `row_number()`" again; the only new thing here is that one
#   tag belongs to two metric families.
#
facts_shares = spark.read.parquet("data/silver/share_counts.parquet")
# Build the map from the DEDUPED `_pairs` built with the registry (TODO 3.3), NOT by
# re-flattening SHARE_COUNT_TAGS — that is the expression that raises
# DUPLICATED_MAP_KEY on `WeightedAverageShares`. `SHARE_ALL` comes from there too.
share_tag_to_metric = F.create_map(*[
    x for _t, _m in _pairs for x in (F.lit(_t), F.lit(_m))
])

shares_resolved = (
    facts_shares
    .filter(F.col("tag").isin(*SHARE_ALL))
    .join(F.broadcast(filings_silver.select("adsh", "cik", "filed")), on="adsh", how="inner")
    .withColumn("metric", F.element_at(share_tag_to_metric, F.col("tag")))
    # weighted-average counts are FLOWS (qtrs=4); shares outstanding is an INSTANT
    .filter(((F.col("metric") == "shares_outstanding") & (F.col("qtrs") == 0)) |
            ((F.col("metric") != "shares_outstanding") & (F.col("qtrs") == 4)))
    .withColumn("_rn", F.row_number().over(
        Window.partitionBy("cik", "ddate", "metric").orderBy(
            F.when(F.col("accounting_std") == "US-GAAP", 1)
             .when(F.col("accounting_std") == "IFRS", 2).otherwise(3),
            F.col("filed").desc())))
    .filter(F.col("_rn") == 1)
    .groupBy("cik", "ddate")
    .pivot("metric", list(SHARE_COUNT_TAGS.keys()))
    .agg(F.first("value"))
)

fact_financials = fact_financials.join(shares_resolved, on=["cik", "ddate"], how="left")

# TODO 3.4d: ACCOUNTING-IDENTITY IMPUTATION — the cheapest coverage win available.
#
# READ FIRST: notes/clean-data-w-pyspark ch.II -> "DataFrame Column
#   Operations" -> "Where operations live — three homes", which lists
#   F.coalesce among the F.* functions.
#
# `liabilities` is the weakest balance-sheet metric at 90.3%, but that is an artifact
# of tagging habit, not of missing information. Measured on annual instants:
#     Liabilities (direct)              6,579   90.3%
#     LiabilitiesAndStockholdersEquity  7,075   97.1%
#     StockholdersEquity (family)       7,092   97.3%
#     Assets                            7,250   99.5%
# Many filers publish a combined "Liabilities and Stockholders' Equity" subtotal and
# never tag a standalone `Liabilities`. But the balance sheet identity says
#     Assets = Liabilities + Equity
# so liabilities is recoverable by subtraction, twice over.
#
# Measured lift: 663 companies have equity plus assets-or-L&SE but NO direct
# `Liabilities` tag. Imputing them takes coverage from 90.3% to **99.4%** — the single
# largest coverage gain in this whole design, for three lines of code. Verified on
# the built table: 18,317 rows AS_FILED, 2,198 IMPUTED_LSE_MINUS_EQUITY, 457
# IMPUTED_ASSETS_MINUS_EQUITY.
#
# Order the fallbacks most-reliable-first. L&SE minus equity is preferred over assets
# minus equity: L&SE is the same subtotal the filer actually printed, so the
# subtraction is internally consistent even if the filer's assets figure is tagged
# with a different scope.
#
# Add `liabilities_source` so the imputation is auditable. An imputed number is NOT an
# as-filed number, and the same discipline that governs `value_source` in Silver
# applies here: never let a derived figure masquerade as a reported one.
fact_financials = (
    fact_financials
    .withColumn(
        "liabilities_source",
        F.when(F.col("liabilities").isNotNull(), F.lit("AS_FILED"))
         .when(F.col("liab_and_equity").isNotNull() & F.col("equity").isNotNull(),
               F.lit("IMPUTED_LSE_MINUS_EQUITY"))
         .when(F.col("assets").isNotNull() & F.col("equity").isNotNull(),
               F.lit("IMPUTED_ASSETS_MINUS_EQUITY"))
    )
    .withColumn(
        "liabilities",
        F.______(                                     # coalesce
            F.col("liabilities"),                     # 1. as filed, always wins
            F.col("liab_and_equity") - F.col("equity"),   # 2. the filer's own subtotal
            F.col("assets") - F.col("equity"),            # 3. the identity, last resort
        )
    )
)

# Sanity-check the identity rather than trusting it. Where all three are present and
# as-filed, |A - (L + E)| / A should be tiny; a filing that fails this badly has a
# tagging problem worth quarantining rather than averaging into a sector rollup.
identity_check = (
    fact_financials
    .filter((F.col("liabilities_source") == "AS_FILED") & F.col("assets").isNotNull())
    .withColumn("resid", F.abs(F.col("assets") - (F.col("liabilities") + F.col("equity")))
                         / F.col("assets"))
)
identity_check.select(F.expr("percentile_approx(resid, array(0.5, 0.95, 0.99))")).show(truncate=False)

# TODO 3.4e: DERIVED METRICS — fill a sparse column from the identity behind it.
#
# READ FIRST: notes/clean-data-w-pyspark ch.II -> "DataFrame Column
#   Operations" -> "Where operations live — three homes" (F.coalesce) and
#   ch.II -> "Conditional DataFrame Column Operations" for the `*_source`
#   provenance columns.
#
# Same principle as the liabilities imputation: if a figure is computable from columns
# already present, a null is a missed opportunity rather than missing data. Two cases
# here, both measured, both with a provenance column.
#
# ---- GROSS PROFIT ----------------------------------------------------------
# The `GrossProfit` tag alone reaches 40.1% of companies — too sparse to
# ship. But gross profit IS revenue minus cost of revenue, and `cost_of_revenue`
# covers 52.4%. Taking the tag first and falling back to the subtraction reaches
# **53.8%**. Still the weakest column in Gold, included because it is the headline
# margin input and the fallback is exact arithmetic, not an estimate.
fact_financials = (
    fact_financials
    .withColumn("gross_profit_source",
        F.when(F.col("gross_profit").isNotNull(), F.lit("AS_FILED"))
         .when(F.col("revenue").isNotNull() & F.col("cost_of_revenue").isNotNull(),
               F.lit("DERIVED_REV_MINUS_COGS")))
    .withColumn("gross_profit",
        F.______(F.col("gross_profit"),
                 F.col("revenue") - F.col("cost_of_revenue")))        # coalesce
)

# EBITDA. This one needs care, because the naive version is a trap. `operating_income`
# + `depreciation_amort` is the standard construction, but D&A tagged with only the
# two obvious tags reaches 55.9% of companies — most filers report it inside the cash
# flow reconciliation under a different name. The eight-tag list in METRIC_TAGS lifts
# D&A to **73.4%**, which is what takes EBITDA from 47.2% to **61.4%**.
#
# A second path exists for companies that report no operating income (common for
# financials): pretax income + interest expense + D&A. That adds the companies the
# first path misses, taking the union to **65.4%**.
#
# Be honest about what this column is. EBITDA is NOT a GAAP or IFRS measure — there is
# no tag for it because no filer reports it in XBRL. Every value here is this
# pipeline's construction, which is exactly why `ebitda_source` is not optional.
# Two companies with the same "EBITDA" may have computed it from different inputs.
fact_financials = (
    fact_financials
    .withColumn("ebitda_source",
        F.when(F.col("operating_income").isNotNull() & F.col("depreciation_amort").isNotNull(),
               F.lit("OPINC_PLUS_DA"))
         .when(F.col("pretax_income").isNotNull() & F.col("interest_expense").isNotNull()
               & F.col("depreciation_amort").isNotNull(),
               F.lit("PRETAX_PLUS_INT_PLUS_DA")))
    .withColumn("ebitda",
        F.coalesce(
            F.col("operating_income") + F.col("depreciation_amort"),
            F.col("pretax_income") + F.col("interest_expense") + F.col("depreciation_amort"),
        ))
)

# `cost_of_revenue` existed only to derive `gross_profit`. Drop it for the same reason
# `liab_and_equity` is dropped: a means to an end is not a mart column.
fact_financials = fact_financials.drop("cost_of_revenue")

# TODO 3.5: derive the ratios worth storing, and NOTHING else.
#
# READ FIRST: notes/clean-data-w-pyspark ch.II -> "Window Functions" ->
#   "Comparing neighbouring rows — `lag()` and `lead()`" for
#   yoy_revenue_growth, and ch.II -> "Conditional DataFrame Column
#   Operations" for the divide-by-zero guard.
#
# A ratio belongs in Gold only if it is used constantly and is easy to get wrong.
# These two qualify; `current_ratio`, `roe`, `debt_to_equity` and the rest do not
# earn a column — they are one division away and their denominators have their own
# null semantics.
#
# Guard every denominator. `F.when(denom != 0, ...)` is not enough: a NULL denominator
# also fails the test and correctly yields null, but a denominator that is legitimately
# zero (a shell company with no revenue) would otherwise raise or produce Infinity.
fact_financials = (
    fact_financials
    .withColumn(
        "net_margin",
        F.when(F.col("revenue") > 0, F.col("net_income") / F.col("revenue"))
    )
    # Unlocked by the new columns. Each guards its denominator with `> 0`, which also
    # handles null (a null comparison is null, so the `when` does not fire).
    .withColumn("gross_margin",
        F.when(F.col("revenue") > 0, F.col("gross_profit") / F.col("revenue")))
    .withColumn("operating_margin",
        F.when(F.col("revenue") > 0, F.col("operating_income") / F.col("revenue")))
    .withColumn("ebitda_margin",
        F.when(F.col("revenue") > 0, F.col("ebitda") / F.col("revenue")))
    # Working capital is a DIFFERENCE, not a ratio — it can legitimately be negative
    # (and is, for most retailers), so there is no denominator to guard.
    .withColumn("working_capital",
        F.col("current_assets") - F.col("current_liabilities"))
    .withColumn("current_ratio",
        F.when(F.col("current_liabilities") > 0,
               F.col("current_assets") / F.col("current_liabilities")))
    # Effective tax rate on a LOSS is meaningless (a tax benefit over negative pretax
    # income gives a positive-looking rate), so require positive pretax income.
    .withColumn("effective_tax_rate",
        F.when(F.col("pretax_income") > 0,
               F.col("income_tax_expense") / F.col("pretax_income")))
    .withColumn("free_cash_flow",
        F.when(F.col("operating_cash_flow").isNotNull() & F.col("capex").isNotNull(),
               F.col("operating_cash_flow") - F.col("capex")))
    # ROE/ROA use PERIOD-END equity and assets, not an average of opening and closing.
    # Average-balance versions are more correct but need the prior period, which makes
    # them window functions rather than row arithmetic. State which convention is used.
    .withColumn("roe",
        F.when(F.col("equity") > 0, F.col("net_income") / F.col("equity")))
    .withColumn("roa",
        F.when(F.col("assets") > 0, F.col("net_income") / F.col("assets")))
    .withColumn(
        "yoy_revenue_growth",
        # Window over the company's own history, ordered by period. `lag` needs the
        # PREVIOUS annual period, so order by `period_end` — not `fiscal_year`, which
        # TODO 3.4's note showed is unreliable.
        F.when(
            F.______("revenue").over(
                Window.partitionBy("cik").orderBy("period_end")
            ) > 0,
            F.col("revenue") / F.lag("revenue").over(
                Window.partitionBy("cik").orderBy("period_end")
            ) - 1
        )
    )
)

# `liab_and_equity` existed only to impute `liabilities`. Drop it: a column that is a
# means to an end does not belong in a mart an analyst reads.
fact_financials = fact_financials.drop("liab_and_equity")

dim_company.write.parquet("data/gold/dim_company.parquet", mode="overwrite")
fact_financials.write.parquet("data/gold/fact_financials.parquet", mode="overwrite")

# TODO 3.6: register the views and answer the question the whole pipeline was for.
# Notice what is NOT in this query: no tag names, no qtrs, no segments predicate, no
# currency handling, no comparative-year ranking. All of it was done once, upstream.
# READ FIRST: notes/big-data-fundamentals ch.III -> "Interacting with
#   DataFrames using PySpark SQL" -> "Executing SQL queries" and "DataFrame
#   API vs SQL queries", plus notes/clean-data-w-pyspark ch.I ->
#   "Understanding Parquet" -> "Parquet and SQL".
#
fact_financials.______("financials")
dim_company.______("companies")

spark.______("""
    SELECT
        c.ticker,
        c.company_name,
        c.sector,
        c.filer_type,
        f.fiscal_year,
        ROUND(f.revenue    / 1e9, 2) AS revenue_bn,
        ROUND(f.net_income / 1e9, 2) AS net_income_bn,
        ROUND(f.net_margin * 100, 1) AS net_margin_pct
    FROM financials f
    JOIN companies  c ON f.cik = c.cik
    WHERE f.revenue IS NOT NULL
      AND c.ticker  IS NOT NULL
      -- latest period per company, with no window function needed in the consumer:
      AND f.period_end = (SELECT MAX(period_end) FROM financials f2 WHERE f2.cik = f.cik)
    ORDER BY revenue_bn DESC
    LIMIT 15
""").show(truncate=False)

# TODO 3.6b: use the hierarchy. The query above groups nothing — it is a leaderboard,
# and it would have worked before TODO 2.2b existed. These two are the ones the
# `sector`/`industry` pair actually unlocks, and they are different SHAPES of question:
#
# READ FIRST: notes/big-data-fundamentals ch.III -> "Interacting with
#   DataFrames using PySpark SQL" -> "Summarising and grouping with SQL" and
#   "Filtering rows with SQL". NOT IN THE NOTES: PERCENTILE_APPROX and SQL
#   window functions.
#
#   sector  (14 buckets)  -> aggregate ACROSS companies. A GROUP BY, a chart axis.
#   industry (444 values) -> rank WITHIN one peer set. A WHERE, or a partition.
#
# Sector-level: margin distribution per SEC sector. Note `is_additive` reasoning in
# action — you cannot AVG a ratio across companies and call it the sector's margin, so
# take the MEDIAN of the per-company ratios instead, which is what the percentile
# function is for.
spark.______("""
    SELECT
        c.sector,
        COUNT(DISTINCT c.cik)                                   AS companies,
        ROUND(SUM(f.revenue) / 1e9, 1)                          AS revenue_bn,
        ROUND(PERCENTILE_APPROX(f.net_margin, 0.5) * 100, 1)    AS median_net_margin_pct,
        ROUND(PERCENTILE_APPROX(f.roa, 0.5) * 100, 1)           AS median_roa_pct
    FROM financials f
    JOIN companies  c ON f.cik = c.cik
    WHERE f.revenue > 0
      AND f.net_margin IS NOT NULL
      AND c.sector <> 'Unknown'
    GROUP BY c.sector
    HAVING COUNT(DISTINCT c.cik) >= 20          -- drop the 1-company sectors
    ORDER BY revenue_bn DESC
""").show(truncate=False)

# Industry-level: the drill-down. Rank companies inside their OWN 444-value peer set,
# which is the comparison an analyst actually wants — a software company's 70% gross
# margin means nothing next to a grocer's 25%, and everything next to another
# software company's 45%.
spark.______("""
    WITH ranked AS (
        SELECT
            c.industry, c.ticker, c.company_name,
            f.gross_margin,
            ______() OVER (PARTITION BY c.industry
                           ORDER BY f.gross_margin DESC) AS rank_in_industry,
            COUNT(*) OVER (PARTITION BY c.industry)       AS peers
        FROM financials f
        JOIN companies  c ON f.cik = c.cik
        WHERE f.gross_margin IS NOT NULL
          AND c.industry <> 'Unknown'
    )
    SELECT industry, ticker, company_name,
           ROUND(gross_margin * 100, 1) AS gross_margin_pct, peers
    FROM ranked
    WHERE rank_in_industry = 1
      AND peers >= 10              -- only industries with a real peer set
    ORDER BY peers DESC
    LIMIT 20
""").show(truncate=False)
```

**Self-Check Assertions (Milestone 3):**
```python
# A surrogate key must be unique. It need not be dense:
assert dim_company.select("company_sk").distinct().count() == dim_company.count()
print("rows:", dim_company.count(),
      "| max company_sk:", dim_company.selectExpr("max(company_sk)").first()[0])

# A dimension must be one row per business key, and that row must be REPRODUCIBLE.
# Uniqueness alone would pass even with .dropDuplicates(["cik"]), so assert
# determinism too: rebuild and confirm the same CIK resolves to the same name/sector.
assert dim_company.count() == dim_company.select("cik").distinct().count()
rebuilt = (
    filings_silver
    .select("cik", "company_name", "sector", "filed", "adsh")
    .withColumn("_rn", F.row_number().over(w_company))
    .filter(F.col("_rn") == 1)
    .select("cik", "company_name", "sector")
)
assert rebuilt.join(dim_company.select("cik", "company_name", "sector"),
                    on=["cik", "company_name", "sector"], how="inner").count() == dim_company.count()

# THE GRAIN ASSERTION. This is the one that proves the wide table is usable: if it
# fails, some (cik, period) has two rows and every SUM() a downstream analyst writes
# double-counts.
assert fact_financials.groupBy("cik", "ddate").count().filter("count > 1").count() == 0

# Coverage must match what the design promised. Print it, do not assume it:
total = fact_financials.select("cik").distinct().count()
for m in ["assets", "net_income", "equity", "operating_cash_flow", "cash",
          "liabilities", "eps_diluted", "operating_income", "revenue"]:
    n = fact_financials.filter(F.col(m).isNotNull()).select("cik").distinct().count()
    print("%-20s %5d / %5d  %5.1f%%" % (m, n, total, 100.0 * n / total))
# Expect to land near the table in the design note above (assets ~99.5%, revenue
# ~76.5%). A metric far BELOW its target means a tag is missing from METRIC_TAGS or
# the INSTANT/FLOW guard is rejecting its rows.

# THE APPLE TEST. Apple files no `Revenues` tag at all, so this is the single best
# check that the coalesce works. Expect revenue = 416.161e9 for period_end 2025-09-30,
# net_income = 112.010e9, assets = 359.241e9 — and note assets is the FY2025 figure,
# NOT the 364.980e9 comparative that the same filing also contains.
fact_financials.filter(F.col("cik") == 320193).orderBy(F.desc("period_end")) \
    .select("period_end", "revenue", "net_income", "assets", "equity").show(5)

# THE IFRS TEST. An IFRS filer must not be a row of nulls. Pick one from
#     dim_company.filter(F.col("filer_type") == "FPI")
# and confirm net_income and equity are populated — they come from `ProfitLoss` and
# `Equity`, which a US-GAAP-only mapping would miss entirely.

# THE EMPTY-AMENDMENT TEST (the trap flagged in TODO 2.1). Find a company whose
# amendment carries no financial rows and confirm its numbers survived from the
# original filing rather than going null:
amended = filings_silver.filter(F.col("is_amendment")).select("cik").distinct()
fact_financials.join(F.broadcast(amended), on="cik") \
    .filter(F.col("revenue").isNull() & F.col("assets").isNull()).count()
# Investigate any row this returns: it is either a genuinely fact-less company or a
# sign that an empty amendment blanked a good original.

# NO FAN-OUT: the wide table cannot have more company-periods than the resolved
# candidate set had cells.
assert fact_financials.count() <= resolved.select("cik", "ddate").distinct().count()

# Ratios must never be Infinity — only null or finite:
assert fact_financials.filter(F.col("net_margin").isin(float("inf"), float("-inf"))).count() == 0
```

> **What Gold cost you, stated plainly.** The wide table is a LOSSY projection. The
> three tag registries declare 82 tag strings, 79 of which appear in this dataset, and
> they capture **3,191,383 of 10,325,515 consolidated rows — 30.9%**, collapsed into 28
> measures. The other 69% is spread across 123,350 distinct tags Gold throws away, plus
> one period grain out of several, and the
> consolidated total out of every segment breakdown. That is the point — but it means
> Gold cannot answer "what was Apple's revenue in Greater China" or "what is this
> company's inventory". Those questions go to `silver/financial_facts.parquet`, which
> is still long, still complete, and still FX-normalized. Gold is the fast path for the
> questions people actually ask; Silver remains the system of record. Say it that
> way in an interview and the simplification reads as a design decision rather than a
> gap.

#### Gold layer ERD — what Milestone 3 leaves on disk

Two tables, and the shape has inverted. Silver was LONG — metrics were rows. Gold is
WIDE — metrics are columns, which is why there is no metric dimension here and nothing
to join for one.

```mermaid
%%{init: {'themeVariables': {
  'primaryColor':'transparent',
  'attributeBackgroundColorOdd':'transparent',
  'attributeBackgroundColorEven':'transparent'
}}}%%
erDiagram
    DIM_COMPANY {
        bigint company_sk PK "monotonically_increasing_id, NOT dense"
        int    cik "the natural key — still present"
        string ticker "null for non-listed filers"
        string company_name
        int    sic "null on 200 companies"
        string sector "SEC, 14 buckets — chart axis"
        string industry "SEC, 444 titles — drill-down"
        string filer_type "FPI / DOMESTIC, from form_base"
        string countryinc "descriptive ONLY, never the regime"
        struct business_address
    }
    FACT_FINANCIALS {
        int    cik FK "natural key, NOT company_sk — see M5"
        string ddate PK "composite: (cik, ddate)"
        date   period_end "ddate parsed. window on THIS"
        int    fiscal_year "calendar year of period_end"
        int    filed "MAX across resolved metrics"
        double assets "23 monetary metrics, USD"
        double liabilities
        string liabilities_source "AS_FILED / IMPUTED_* — check it"
        double revenue
        double net_income
        double _20_more_monetary
        double eps_basic "NATIVE ccy, not USD"
        double eps_diluted "NATIVE ccy, not USD"
        string eps_uom "which ccy the two EPS are in"
        double shares_outstanding "instant"
        double shares_basic_wavg "flow"
        double shares_diluted_wavg "flow"
        double ebitda "DERIVED, not a filed tag"
        string ebitda_source "OPINC_PLUS_DA / PRETAX_PLUS_INT_PLUS_DA"
        double net_margin "11 more derived ratios"
    }

    DIM_COMPANY ||--o{ FACT_FINANCIALS : "cik — a NATURAL key join"
```

| Table | Rows | Cols | Grain |
|---|---|---|---|
| `gold/dim_company.parquet` | 7,658 | 12 | one company (Type 1, current state) |
| `gold/fact_financials.parquet` | 32,227 | 50 | one (cik, ddate) — annual periods |

Three things to read off this diagram, because each is a deliberate compromise that
Milestone 5 then closes:

- **The fact joins on `cik`, a natural key.** A strict star would carry
  `company_sk`. That is the single biggest Kimball gap here, and it is why a 2025 fact
  inherits 2026's sector label.
- **`period_end` and `fiscal_year` are degenerate date attributes on the fact**, not a
  `dim_date`. Fine for one grain, useless for "compare everyone's Q3".
- **Flows and instants share a row.** `revenue` (qtrs=4) and `assets` (qtrs=0) sit side
  by side because an analyst wants them together — two grains in one table, which
  `fact_financials_annual` / `fact_balance_instant` separate in Milestone 5.

---

### Milestone 5: The Compliant Kimball Star — SCD2, Conformed Dimensions & the Enterprise Bus

**Skills practiced:** SCD Type 2 (`F.lag`, `eqNullSafe` change detection, `F.lead` for validity ranges, `9999-12-31` sentinel), `F.sequence`/`F.explode` for a date spine, surrogate-key lookup joins, grain-separated fact tables, `FULL OUTER JOIN` views, `createOrReplaceTempView`, `F.broadcast`.

Milestone 3 built the mart people actually query. This milestone builds the **warehouse
underneath it** — the version that survives a design review. Everything here is driven
by a measurement from §4 or Milestone 3, not by orthodoxy for its own sake.

Seven tables. Two facts sharing four conformed dimensions, plus a long fact for DS —
Kimball's **enterprise bus architecture**:

```
                      dim_date ──────┐
                                     │
dim_company_scd2 ───┐          ┌─────┴──────────────────────┐
                    ├──────────┤ fact_financials_annual     │  flows   (qtrs=4)
dim_filing ─────────┤          ├────────────────────────────┤
                    ├──────────┤ fact_balance_instant       │  instants(qtrs=0)
dim_metric ─────────┘          ├────────────────────────────┤
                               │ fact_metric_long           │  DS / drill-down
                               └────────────────────────────┘

vw_financials_wide  = annual FULL OUTER JOIN instant   -> what BI selects from
vw_dim_company_current = dim_company_scd2 WHERE is_current -> what 90% of queries want
```

```python
from pyspark.sql import Window
import pyspark.sql.functions as F

filings_silver = spark.read.parquet("data/silver/filings_clean.parquet")
facts_silver   = spark.read.parquet("data/silver/financial_facts.parquet")
facts_pershare = spark.read.parquet("data/silver/per_share_facts.parquet")

# `METRIC_TAGS`, `tag_to_metric` and `INSTANT_METRICS` / `FLOW_METRICS` come from
# TODO 3.3. In a notebook they carry across cells; in a script, import them or
# re-declare them here. TODO 5.6 needs them to build the long fact.

# ============================================================================
# TODO 5.1: dim_date — the conformed date dimension
# ============================================================================
# READ FIRST: notes/clean-data-w-pyspark ch.I -> "Intro to Data Cleaning
#   with Apache Spark" -> "Example Spark schema" for StructType/StructField
#   and the nullable flag the sentinel row depends on, plus
#   notes/pyspark-101 ch.II -> "Generating and flattening arrays".
#
# Why this is first, and why it is not optional. Measured on consolidated facts:
# 234 distinct `ddate` values across **13** distinct fiscal month-end patterns —
#     1231: 39,430 filings · 0331: 26,539 · 0630: 20,643 · 0930: 11,530
#     0131:  3,678 · 0430:  3,254 · 0731: 3,005 · 0531: 2,833 · ...
# A warehouse whose only time column is `fiscal_year` cannot answer "compare every
# company's most recent full year" without mixing periods that ended eleven months
# apart. `dim_date` is where the fiscal-vs-calendar distinction gets resolved ONCE.
#
# Build a DENSE spine, not a distinct-values list. A date dimension must contain dates
# no fact references, or `WHERE d.month = 2` silently excludes companies that have no
# February period end. F.sequence + F.explode is the idiom (same one TODO 2.6b used
# for the FX calendar).
#
# `date_key` is an INTEGER yyyyMMdd, not a date. That is deliberate Kimball practice:
# an integer key joins faster, sorts correctly, and — the real reason — lets you
# reserve sentinel values (e.g. 99991231 for "unknown" or "still current") that a
# date type cannot hold without nulls. Nulls in a dimension key break inner joins.
# PICK THE BOUNDS FROM THE DATA, not from the quarters you downloaded. Measured on
# consolidated facts, `ddate` spans **10111231 to 20320630**:
#   - the low end is CORRUPT — year 1011, a filer typo SEC passed through
#   - the high end is legitimate — lease and debt maturity schedules run years out
#   - `sub.period` starts at 20181231, already before a 2019 spine would begin
#   - 136 distinct `ddate` values across 1,828 rows fall outside 2019-2027; a
#     1990-2035 spine leaves only 6 rows out (ddate 10111231 and 19880531)
# A spine that is too narrow does not error. It leaves `date_key` NULL on those facts,
# and an inner join to `dim_date` would then DROP them silently.
#
# Two decisions, and make them separately:
#   1. SPINE RANGE — wide enough to cover every plausible period end (1990-2035 here).
#   2. IMPLAUSIBLE DATES — do not widen the spine to year 1011 to accommodate a typo.
#      Those belong in quarantine, the same as TODO 1.4's `IMPLAUSIBLE_QTRS`. Catch
#      them with a predicate, not by stretching the calendar.
date_spine = (
    spark.range(1).select(
        F.______(F.lit("1990-01-01").cast("date"),      # sequence
                 F.lit("2035-12-31").cast("date"),
                 F.expr("INTERVAL 1 DAY")).alias("d")
    )
    .select(F.______("d").alias("calendar_date"))        # explode
)

dim_date = (
    date_spine
    .withColumn("date_key", F.date_format("calendar_date", "yyyyMMdd").cast("int"))
    .withColumn("year",     F.______("calendar_date"))
    .withColumn("quarter",  F.______("calendar_date"))
    .withColumn("month",    F.______("calendar_date"))
    .withColumn("month_end_mmdd", F.date_format("calendar_date", "MMdd"))
    # Is this date a month end? `last_day` gives the last day of that month.
    .withColumn("is_month_end", F.col("calendar_date") == F.______("calendar_date"))
    # Is it a CALENDAR quarter end? Distinct from a FISCAL quarter end, which depends
    # on the company — which is exactly why the fact table needs this dimension and
    # not just a `fiscal_year` integer.
    .withColumn("is_quarter_end",
        F.col("is_month_end") & F.col("month").isin(3, 6, 9, 12))
    .withColumn("is_calendar_year_end",
        F.col("is_month_end") & (F.col("month") == 12))
)

# Append the sentinel row. Kimball: every dimension carries an "unknown" member so
# facts never need a NULL foreign key.
#
# ---- AND IT WILL NOT BUILD AS WRITTEN --------------------------------------
# `F.explode()` produces a column that Spark marks
# `nullable = False` — an exploded array element cannot be null, so Catalyst records
# that in the schema. Reusing `dim_date.schema` for a row whose `calendar_date` IS
# null therefore fails verification before any job runs:
#     PySparkValueError: [CANNOT_BE_NONE] Argument `obj` can not be None.
#
# Check it yourself rather than taking this on faith — nullability is invisible in
# `.show()` and `printSchema()` is the only place it surfaces:
#     dim_date.schema["calendar_date"].nullable      # False
#     dim_date.schema["date_key"].nullable           # True  (date_format -> cast)
#
# So the sentinel needs a schema where the field is nullable. Rebuild the StructType
# with every field relaxed, and note that this is ONLY for the one-row literal — the
# real spine keeps its stricter schema, and `unionByName` widens the result.
sentinel_schema = StructType([
    StructField(f.name, f.dataType, ______) for f in dim_date.schema.fields   # nullable
])

dim_date = dim_date.unionByName(
    spark.createDataFrame(
        [(None, 99991231, 9999, 4, 12, "1231", True, True, True)],
        ______                                   # sentinel_schema, not dim_date.schema
    ).select(dim_date.columns),
    allowMissingColumns=True
)

# ============================================================================
# TODO 5.2: dim_company as SCD TYPE 2 — point-in-time correctness
# ============================================================================
# READ FIRST: notes/clean-data-w-pyspark ch.II -> "Window Functions" ->
#   "Comparing neighbouring rows — `lag()` and `lead()`" and
#   "The null-comparison trap — `eqNullSafe()`". Read the second one BEFORE
#   writing the change detection; it is the whole bug. Then ch.II ->
#   "DataFrame Column Operations" -> "Date columns" for F.date_sub().
#
# Milestone 3's Type 1 dimension overwrites history. Measured on the 7,658 CIKs that
# file a periodic report, that is actively destroying information:
#     377 CIKs report more than one `name`       (renames: Facebook -> Meta)
#     389 CIKs report more than one `afs`        (accelerated-filer status changes)
#     227 CIKs report more than one `stprba`     (HQ moves; `state_hq` below)
#     179 CIKs report more than one `sic`        (reclassification)
#     179 CIKs report more than one `industry`   (1:1 with sic, so identical count)
#     158 CIKs report more than one `sector`     (the sic change crossed a boundary)
#      46 CIKs report more than one `countryba`  (`country_hq` below)
# Under Type 1, Blink Charging's 2025 facts join to a dimension row that calls it
# "Technology" because its 2026 10-K was reclassified. SCD2 fixes that: the 2025 fact
# joins to the version that was live in 2025.
#
# THE ALGORITHM, in four steps. Each one has a trap.
#
# Step 1 — build a per-date snapshot of the attributes. `filed` is a date, not a
# timestamp, and a company can file twice in one day (a 10-Q and an 8-K). Collapse to
# ONE snapshot per (cik, filed) deterministically or the change detection below sees
# phantom flip-flops.
# Start with ALL of these to SEE the churn, then read the note after TODO 5.2 step 4
# and cut it down. The exercise is in making the choice, not in being handed it.
SCD2_ATTRS = ["company_name", "sic", "sector", "country_hq", "state_hq", "afs"]
# SCD2_ATTRS = ["company_name", "sic"]              # <- the considered version
#
# NOTE WHAT IS AND IS NOT FREE TO TRACK HERE, because it is not obvious and it is the
# only interesting question about this list.
#
# `sector` and `industry` are both PURE FUNCTIONS of `sic`. `sic` is
# already tracked, so adding any of them to this list produces **zero** extra
# versions: they can only change on a filing where `sic` changed, which already opens
# a version. Tracking them costs nothing and buys a dimension that can answer "what
# industry was this company classified under when it filed".
#
# The corollary is that `sector` is REDUNDANT in the list as it stands — it is
# carried along for readability, not because it detects anything `sic` misses. Adding
# `industry` is the same kind of redundancy, which is why the considered version
# above tracks `sic` alone and lets both derived levels ride on it.
#
# `afs`, `state_hq` and `country_hq` are the opposite: independent of `sic`, volatile,
# and each one genuinely manufactures versions (see the Bakkt walkthrough below).
# That is the real distinction — not "how many attributes" but "is this attribute
# derived from one you already track".

# `countryba` and `stprba` DO NOT EXIST on `filings_silver`. TODO 2.3 packed them into
# the `business_address` struct and dropped the flat columns, so selecting them by
# their original names raises AnalysisException [UNRESOLVED_COLUMN]. Unpack the struct
# fields back out, under names that say what they are. This is the ordinary cost of a
# nested column: it has to be addressed by path, not by the old flat name.
w_day = Window.partitionBy("cik", "filed_d").orderBy(F.col("accepted").desc(), F.col("adsh"))
snapshots = (
    filings_silver
    .withColumn("filed_d", F.to_date(F.col("filed").cast("string"), "yyyyMMdd"))
    # struct fields -> flat columns for change detection
    .withColumn("country_hq", F.col("business_address.______"))     # country
    .withColumn("state_hq",   F.col("business_address.______"))     # state
    .withColumn("_r", F.______().over(w_day))
    .filter(F.col("_r") == 1)
    .select("cik", "filed_d", "adsh", *SCD2_ATTRS)
)

# Step 2 — change detection. Compare each snapshot to the PREVIOUS one for that CIK
# and keep only the rows where something actually changed.
#
# ---- THE TRAP --------------------------------------------------------------
# Use `eqNullSafe`, not `!=`. `sic` is null for 3.0% of filings, and
# `null != null` evaluates to NULL — which is not True, so a genuine null-to-null
# non-change would be dropped, but worse, a null-to-value CHANGE is also NULL and
# gets dropped too. `eqNullSafe` treats null as a comparable value, which is what
# change detection requires.
w_hist = Window.partitionBy("cik").orderBy("filed_d")

changes = snapshots
for a in SCD2_ATTRS:
    changes = changes.withColumn("_prev_" + a, F.______(a).over(w_hist))   # lag

# A row opens a new version if it is the FIRST snapshot for the CIK, or if any
# tracked attribute differs from the previous snapshot.
is_first = F.col("_prev_company_name").isNull() & F.col("_prev_sic").isNull() & F.col("_prev_afs").isNull()
any_changed = None
for a in SCD2_ATTRS:
    c = ~F.col(a).______(F.col("_prev_" + a))          # eqNullSafe, negated
    any_changed = c if any_changed is None else (any_changed | c)

versions = (
    changes
    .withColumn("is_new_version", is_first | any_changed)
    .filter(F.col("is_new_version"))
    .drop(*["_prev_" + a for a in SCD2_ATTRS], "is_new_version")
)

# Step 3 — close each version with the day before the next one opens. `F.lead` looks
# forward; the last version per CIK gets the 9999-12-31 sentinel, NOT null, so a
# BETWEEN range join always matches exactly one row.
w_ver = Window.partitionBy("cik").orderBy("valid_from")

dim_company_scd2 = (
    versions
    .withColumnRenamed("filed_d", "valid_from")
    .withColumn("valid_to",
        F.______(F.______("valid_from").over(w_ver), 1))     # date_sub(lead(...), 1)
    .withColumn("valid_to",
        F.______(F.col("valid_to"), F.lit("9999-12-31").cast("date")))   # coalesce
    .withColumn("is_current", F.col("valid_to") == F.lit("9999-12-31").cast("date"))
    .withColumn("version_num", F.______().over(w_ver))        # row_number
    # Step 4 — the surrogate key. One per VERSION, not one per company. This is the
    # whole point: `company_sk` is what a fact joins to, and two facts from different
    # years for the same CIK legitimately join to different `company_sk` values.
    .withColumn("company_sk", F.______())
)

# MEASURED RESULT, so you can check your own run: 9,267 versions over 7,658
# companies. All four integrity assertions below pass — one current row per CIK, zero
# overlapping ranges, zero gaps, unique surrogate keys.
#
# NOW LOOK AT WHAT YOU ACTUALLY TRACKED, because this is the real lesson of SCD2 and
# it is not in the mechanics. Bakkt Holdings (cik 1820302) produces SIX versions:
#
#   version  company_name          sic   state_hq  afs   valid_from  valid_to
#   1        BAKKT HOLDINGS, INC.  6199  GA      2-ACC   2025-03-20  2025-05-11
#   2        BAKKT HOLDINGS, INC.  6199  GA      4-NON   2025-05-12  2025-08-10
#   3        BAKKT HOLDINGS, INC.  6199  GA      2-ACC   2025-08-11  2025-11-11
#   4        BAKKT HOLDINGS, INC.  6199  NY      2-ACC   2025-11-12  2026-03-18
#   5        BAKKT, INC.           6199  NY      2-ACC   2026-03-19  2026-08-09
#   6        BAKKT, INC.           6199  GA      2-ACC   2026-08-10  9999-12-31
#
# Only ONE of those five transitions is history worth keeping: version 5, the rename
# to BAKKT, INC. The rest are noise:
#   - `afs` flip-flops 2-ACC -> 4-NON -> 2-ACC. Accelerated-filer status is recomputed
#     from public float each year and genuinely oscillates near the threshold.
#   - `state_hq` oscillates GA -> NY -> GA. This is the BUSINESS ADDRESS on whichever
#     form was filed, and filers are inconsistent about which office they list.
#
# This is the SCD2 design decision nobody mentions: **which attributes you track is
# the whole design.** Track too many and your dimension churns, every fact joins to a
# different version, and `COUNT(DISTINCT company_sk)` stops meaning anything. Decide
# per attribute:
#   TRACK (real history, changes are meaningful):  company_name, sic, sector
#   DO NOT TRACK (volatile or administrative):     afs, state_hq, country_hq
# Then re-run and compare the version count. Dropping the three volatile attributes
# from SCD2_ATTRS should collapse the version count substantially — closer to the
# ~380 renames + ~182 sic changes that are genuine.
#
# Keep the untracked attributes in the dimension as TYPE 1 columns (current value,
# overwritten) — a hybrid Type 1 + Type 2 dimension, which Kimball calls **Type 6**.
# That way `afs` is still queryable, it just does not manufacture versions.

# The convenience view. Kimball purists range-join on validity; everyone else just
# wants today's attributes, and making them write the filter themselves is how you
# get silently wrong dashboards.
dim_company_scd2.______("dim_company_scd2")
spark.sql("""
    CREATE OR REPLACE TEMP VIEW vw_dim_company_current AS
    SELECT * FROM dim_company_scd2 WHERE is_current
""")

# ============================================================================
# TODO 5.3: dim_filing — provenance, the gap a quant notices first
# ============================================================================
# READ FIRST: notes/clean-data-w-pyspark ch.II -> "Conditional DataFrame
#   Column Operations" for `filing_regime`, and ch.II -> "Partitioning and
#   Lazy Processing" for `filing_sk`.
#
# NOTE THE POPULATION, which is deliberately WIDER than `fact_financials`. This counts
# every consolidated fact on every periodic form — all tags, all `qtrs`, amendments
# included — not the annual METRIC_TAGS subset Gold keeps. That is the right base for
# a provenance dimension: `dim_filing` covers every filing, so its multi-filing stat
# should too. Reproduce it with Bronze `num` filtered to
# `segments IS NULL AND coreg IS NULL`, joined to `sub` on the ten periodic forms,
# grouped by (cik, ddate), counting distinct `adsh` — 64.5% of groups draw from more
# than one filing. Dropping amendments breaks the match, which is the policy (b)
# decision in TODO 2.1 showing up in the data.
# Measured: **57,178 of 88,630** (cik, ddate) groups draw facts from MORE THAN ONE
# filing. Milestone 3's Gold cannot answer "which filing did this number come from",
# which makes it unauditable — and audit trail is the whole reason a financial
# warehouse exists.
#
# This is a classic Kimball dimension over a transaction identifier. Note it carries
# `is_amendment` and the filing REGIME, so "as originally filed" vs "as restated"
# becomes a WHERE clause instead of a rebuild.
dim_filing = (
    filings_silver
    .select("adsh", "cik", "form", "form_base", "is_amendment", "fy", "fp",
            "filed", "accepted", "prevrpt", "detail", "nciks", "accounting_std_filing")
    .withColumn("filing_regime",
        F.when(F.col("form_base") == "20-F", F.lit("FOREIGN_20F"))
         .when(F.col("form_base") == "40-F", F.lit("CANADIAN_40F"))
         .when(F.col("form_base") == "10-KT", F.lit("US_TRANSITION"))
         .______(F.lit("US_DOMESTIC")))
    .withColumn("filed_date_key", F.col("filed").cast("int"))
    .withColumn("filing_sk", F.______())
    .dropDuplicates(["adsh"])          # adsh is the natural key; assert it below
)

# ============================================================================
# TODO 5.4: dim_metric — metric metadata, now that metrics are rows again
# ============================================================================
# READ FIRST: notes/clean-data-w-pyspark ch.I -> "Intro to Data Cleaning
#   with Apache Spark" -> "Example Spark schema" (building a DataFrame from
#   a Python list plus a DDL schema string).
#
# Milestone 3's Gold has no metric dimension, because there metrics are COLUMNS. The
# long fact in TODO 5.6 makes them rows again, so a dimension earns its place — but
# keyed on the CANONICAL metric, not on the raw XBRL tag. That is the difference
# between a dimension an analyst can use and a 580,918-row tag lookup they cannot.
#
# `statement` is the attribute that makes this dimension worth having: it is how a BI
# tool groups measures into Income Statement / Balance Sheet / Cash Flow without
# hardcoding a list.
# MUST cover every metric that reaches `fact_metric_long`, or the join at TODO 5.6
# quietly guts the fact table. A nine-row version leaves 15 of the 23 monetary
# metrics with NO dimension row — capex, current_assets, current_liabilities,
# depreciation_amort, financing_cash_flow, gross_profit, income_tax_expense,
# interest_expense, investing_cash_flow, operating_expenses, ppe_net, pretax_income,
# retained_earnings, sbc_expense, sga_expense. An inner join drops them; a left join
# nulls `is_additive` and `is_instant`, which are the exact two columns this dimension
# exists to supply. Either way the BI guardrail is gone and nothing raises.
#
# All 28 output measures are here; `liab_and_equity` and `cost_of_revenue` are absent
# deliberately — they never leave Milestone 3's intermediate stage.
#
# Note `shares_outstanding` is an INSTANT while the two weighted averages are FLOWS —
# the same distinction TODO 3.4c-bis enforces with `qtrs`. It has to survive into the
# dimension, or an analyst will average a point-in-time count over a year.
METRIC_META = [
    # (metric,                statement,        is_instant, is_additive, sign_convention)
    # ---- income statement ----
    ("revenue",               "INCOME",         False, True,  "POSITIVE"),
    ("net_income",            "INCOME",         False, True,  "SIGNED"),
    ("operating_income",      "INCOME",         False, True,  "SIGNED"),
    ("pretax_income",         "INCOME",         False, True,  "SIGNED"),
    ("income_tax_expense",    "INCOME",         False, True,  "SIGNED"),
    ("gross_profit",          "INCOME",         False, True,  "SIGNED"),
    ("operating_expenses",    "INCOME",         False, True,  "POSITIVE"),
    ("sga_expense",           "INCOME",         False, True,  "POSITIVE"),
    ("interest_expense",      "INCOME",         False, True,  "POSITIVE"),
    # ---- cash flow ----
    ("operating_cash_flow",   "CASH_FLOW",      False, True,  "SIGNED"),
    ("investing_cash_flow",   "CASH_FLOW",      False, True,  "SIGNED"),
    ("financing_cash_flow",   "CASH_FLOW",      False, True,  "SIGNED"),
    ("capex",                 "CASH_FLOW",      False, True,  "POSITIVE"),
    ("depreciation_amort",    "CASH_FLOW",      False, True,  "POSITIVE"),
    ("sbc_expense",           "CASH_FLOW",      False, True,  "POSITIVE"),
    # ---- balance sheet (instants) ----
    ("assets",                "BALANCE_SHEET",  True,  True,  "POSITIVE"),
    ("liabilities",           "BALANCE_SHEET",  True,  True,  "POSITIVE"),
    ("equity",                "BALANCE_SHEET",  True,  True,  "SIGNED"),
    ("cash",                  "BALANCE_SHEET",  True,  True,  "POSITIVE"),
    ("current_assets",        "BALANCE_SHEET",  True,  True,  "POSITIVE"),
    ("current_liabilities",   "BALANCE_SHEET",  True,  True,  "POSITIVE"),
    ("retained_earnings",     "BALANCE_SHEET",  True,  True,  "SIGNED"),
    ("ppe_net",               "BALANCE_SHEET",  True,  True,  "POSITIVE"),
    # ---- per share: NOT additive, and NOT in USD (see `eps_uom`) ----
    ("eps_basic",             "PER_SHARE",      False, False, "SIGNED"),
    ("eps_diluted",           "PER_SHARE",      False, False, "SIGNED"),
    # ---- share counts: unitless; outstanding is an INSTANT, the wavgs are FLOWS ----
    ("shares_outstanding",    "SHARE_COUNT",    True,  False, "POSITIVE"),
    ("shares_basic_wavg",     "SHARE_COUNT",    False, False, "POSITIVE"),
    ("shares_diluted_wavg",   "SHARE_COUNT",    False, False, "POSITIVE"),
]
assert len(METRIC_META) == ______, f"expected 28 measures, got {len(METRIC_META)}"
# `fact_metric_long` is built from METRIC_TAGS only (monetary), so its metric set is a
# SUBSET of this; EPS and share counts enter dim_metric so the dimension is complete
# for the wide fact too. Assert the direction that actually matters:
_long_metrics = set(METRIC_TAGS.keys()) - {"liab_and_equity", "cost_of_revenue"}
assert _long_metrics ______ {m[0] for m in METRIC_META}, \
    f"metrics with no dim_metric row: {_long_metrics - {m[0] for m in METRIC_META}}"
dim_metric = (
    spark.createDataFrame(
        METRIC_META,
        "metric string, statement string, is_instant boolean, is_additive boolean, sign_convention string")
    # `is_additive` is the column that stops a BI tool summing EPS across companies.
    # A non-additive measure in an additive fact table is a classic Kimball footgun;
    # declaring it here is how you disarm it.
    .withColumn("metric_sk", F.______())
)

# ============================================================================
# TODO 5.5: the two GRAIN-SEPARATED fact tables
# ============================================================================
# READ FIRST: notes/clean-data-w-pyspark ch.IV -> "Data validation" ->
#   "Validating via joins" for the point-in-time range join, and notes/big-
#   data-fundamentals ch.III -> "Executing SQL queries" for the FULL OUTER
#   view. The alias requirement is a Spark rule, in neither note.
#
# Kimball's rule: one grain per fact table. Flows (`qtrs = 4`, a duration) and instants
# (`qtrs = 0`, a point in time) are different grains, and merging them — as Milestone 3
# deliberately does in TODO 3.4b — means the table's grain statement needs a caveat.
# Here they are separate, and each table's grain is stated without one.
#
# Both reference dimensions by SURROGATE KEY ONLY. That is the requirement Milestone 3
# fails (it carries natural key `cik`), and closing it is mostly mechanical: join the
# SCD2 dimension on the validity range so each fact picks up the company version that
# was live when the filing was made.
#
# ---- THE RANGE JOIN --------------------------------------------------------
# This is the one genuinely new join shape in this milestone:
#     fact.filed BETWEEN dim.valid_from AND dim.valid_to
# It is not an equi-join, so Spark cannot hash it — expect a BroadcastNestedLoopJoin.
# That is acceptable ONLY because `dim_company_scd2` is small (a few thousand rows);
# broadcast it explicitly and check `.explain()` to confirm. On a large dimension this
# shape is a performance trap and you would pre-compute the key instead.
# `fact_financials.parquet` carries `filed_d` because TODO 3.4b kept it. That column is
# the EFFECTIVE DATE for the point-in-time join: the company version to attach is the
# one that was live when the filing was made, not when the period ended.
resolved_annual = spark.read.parquet("data/gold/fact_financials.parquet")   # from M3

# ALIAS BOTH SIDES. `resolved_annual` and `dim_company_scd2` both have a `cik` column,
# and a non-equi join condition cannot use the `on="cik"` string form that would
# coalesce them. Without aliases, `F.col("cik")` is ambiguous and Spark raises
# AMBIGUOUS_REFERENCE; worse, the output would carry two `cik` columns.
def attach_keys(df):
    """Swap natural keys (cik, ddate) for surrogate keys (company_sk, date_key)."""
    f = df.alias("f")
    d = dim_company_scd2.select("cik", "company_sk", "valid_from", "valid_to").alias("d")
    return (
        f
        .join(F.______(d),                                   # broadcast
              on=(F.col("f.cik") == F.col("d.cik")) &
                 (F.col("f.filed_d") >= F.col("d.valid_from")) &
                 (F.col("f.filed_d") <= F.col("d.valid_to")),
              how="left")
        .join(F.broadcast(dim_date.select("date_key").alias("dt")),
              on=F.col("dt.date_key") == F.col("f.ddate").cast("int"),
              how="left")
        # Drop the natural keys and the dimension's duplicate cik. A Kimball fact
        # references dimensions by surrogate key ONLY — leaving `cik` on the fact is
        # the compliance gap this function exists to close.
        .select("f.*", "d.company_sk", "dt.date_key")
        .drop("cik", "filed", "filed_d", "ddate")
    )

# Quarantine implausible period ends BEFORE attaching keys, so a corrupt `ddate` is a
# recorded rejection rather than a null surrogate key. Measured: `ddate` reaches back
# to 10111231 (year 1011). The spine deliberately does not cover that.
PLAUSIBLE_DDATE = (F.col("ddate") >= "19900101") & (F.col("ddate") <= "20351231")

rejected_dates = resolved_annual.filter(~PLAUSIBLE_DDATE)
rejected_dates.write.parquet("data/quarantine/gold_bad_ddate.parquet", mode="overwrite")
print("quarantined implausible ddate rows:", rejected_dates.count())

resolved_annual = resolved_annual.filter(PLAUSIBLE_DDATE)

# `fact_financials_annual` — grain: one row per (company_sk, date_key). FLOWS only.
FLOW_COLS = ["revenue", "net_income", "operating_income", "operating_cash_flow"]
fact_financials_annual = attach_keys(
    resolved_annual
    .select("cik", "ddate", "filed_d", "period_end", *FLOW_COLS)
    # at least one flow must be present, or the row is an empty shell
    .filter(F.______(*[F.col(c).isNotNull() for c in FLOW_COLS]))
)

# `fact_balance_instant` — grain: one row per (company_sk, date_key). INSTANTS only.
INSTANT_COLS = ["assets", "liabilities", "equity", "cash", "liabilities_source"]
fact_balance_instant = attach_keys(
    resolved_annual
    .select("cik", "ddate", "filed_d", "period_end", *INSTANT_COLS)
    .filter(F.col("assets").isNotNull() | F.col("equity").isNotNull())
)

# The BI view. Analysts want revenue and assets on one row; the warehouse wants clean
# grains. A FULL OUTER JOIN gives both — and it must be FULL, not inner: a company
# that reports a balance sheet but no income statement (or vice versa) must not
# silently vanish from the mart.
fact_financials_annual.______("f_annual")
fact_balance_instant.______("f_instant")
spark.sql("""
    CREATE OR REPLACE TEMP VIEW vw_financials_wide AS
    SELECT
        COALESCE(a.company_sk, i.company_sk) AS company_sk,
        COALESCE(a.date_key,   i.date_key)   AS date_key,
        COALESCE(a.period_end, i.period_end) AS period_end,
        a.revenue, a.net_income, a.operating_income, a.operating_cash_flow,
        i.assets, i.liabilities, i.equity, i.cash, i.liabilities_source
    FROM f_annual a
    FULL OUTER JOIN f_instant i
      ON a.company_sk = i.company_sk AND a.date_key = i.date_key
""")

# ============================================================================
# TODO 5.6: fact_metric_long — the DS / drill-down fact
# ============================================================================
# READ FIRST: notes/clean-data-w-pyspark ch.II -> "Window Functions" ->
#   "Ranking with `row_number()`", and re-read "What a window actually is"
#   before choosing the partition key — the `qtrs` bug below is entirely a
#   partition-key mistake.
#
# Grain: one row per (company_sk, date_key, metric_sk). This is the table that lets a
# data scientist pull an arbitrary metric set without a schema change, and lets an
# analyst drill from a dashboard number to the exact XBRL tag behind it.
#
# It keeps BOTH values and the provenance: `value_usd` for comparison, `value_native`
# plus `uom_native` for audit, `tag` and `version` so the number is traceable to the
# filing, and `is_latest_for_period` so "as originally filed" is still answerable.
#
# This table deliberately KEEPS `cik`, `ddate` and `adsh`. Drill-down is its whole
# purpose — an analyst arriving from a dashboard needs the accession number to open
# the actual filing, and a surrogate key cannot be pasted into EDGAR. Run it through
# `attach_keys` as well if strict compliance matters more than usability here.
#
# Why this is Kimball and not a regression to Silver: it is keyed on the CONFORMED
# dimensions and restricted to the canonical metric set. Silver has 10.3M consolidated
# facts across every tag; this has one row per company-period-metric, dimensionally
# conformed. Same shape, different contract.
fact_metric_long = (
    facts_silver
    .filter(F.col("tag").isin(*[t for tags in METRIC_TAGS.values() for t in tags]))
    .filter(F.col("uom") == "USD")
    .join(F.broadcast(filings_silver.select("adsh", "cik", "filed", "is_amendment")),
          on="adsh", how="inner")
    .withColumn("metric", F.element_at(tag_to_metric, F.col("tag")))
    .select(
        "cik", "ddate", "metric", "adsh", "tag", "version", "qtrs",
        F.col("value").alias("value_usd"),
        F.col("value_raw").alias("value_native"),
        F.col("uom_raw").alias("uom_native"),
        "fx_rate", "value_source", "accounting_std", "is_amendment",
    )
    # Flag, do not filter. A quant wants the restatement history; a dashboard wants
    # one number. One table can serve both if the flag is present.
    #
    # !!! `qtrs` MUST BE IN THE PARTITION. THIS IS THE SUBTLEST BUG IN MILESTONE 5 !!!
    #
    # This table keeps `qtrs` in its projection and does not filter on it, so one
    # (cik, ddate, metric) holds SEVERAL DIFFERENT MEASUREMENTS. For revenue at a
    # fiscal year end: qtrs=1 is Q4 alone, qtrs=2 is H2, qtrs=3 is nine months,
    # qtrs=4 is the full year. Measured here: 208,390 cells span more than one `qtrs`.
    #
    # Partition without `qtrs` and the window ranks a QUARTERLY figure against an
    # ANNUAL one, then flags exactly one of them as "latest". Measured: 208,653
    # legitimate rows lose their flag — a dashboard filtering on
    # `is_latest_for_period` silently drops three quarters of a real company's
    # reported durations. Concretely, cik 1774170 at ddate 20231231 reports revenue
    # of $34.6M (qtrs=1), $100.9M (qtrs=3) and $133.7M (qtrs=4); without `qtrs` in
    # the partition, two of those three vanish behind the flag.
    #
    # AND NOTE WHAT THIS DOES TO THE SELF-CHECK BELOW. The assert in TODO 5.7 that
    # counts one latest row per (cik, ddate, metric) PASSES on the broken version and
    # FAILS on the correct one. The assert encodes the bug. Fix the assert too — it
    # must assert one latest row per (cik, ddate, metric, QTRS).
    #
    # `filed` ties as well: same-day restatements are common in this dataset, so add
    # `adsh` as a total tie-break or the flag moves between runs.
    .withColumn("is_latest_for_period",
        F.______().over(Window.partitionBy("cik", "ddate", "metric", "______")
                              .orderBy(F.col("filed").desc(), F.col("______"))) == 1)
)

# ============================================================================
# TODO 5.7: write the star, then prove it is one
# ============================================================================
# READ FIRST: notes/clean-data-w-pyspark ch.IV -> "Data validation" ->
#   "Complex rule validation" and "Finding what failed validation — anti
#   joins" (the orphan checks are anti joins).
#
for name, df in [
    ("dim_date", dim_date), ("dim_company_scd2", dim_company_scd2),
    ("dim_filing", dim_filing), ("dim_metric", dim_metric),
    ("fact_financials_annual", fact_financials_annual),
    ("fact_balance_instant", fact_balance_instant),
    ("fact_metric_long", fact_metric_long),
]:
    df.write.parquet(f"data/gold/{name}.parquet", mode="overwrite")
```

**Self-Check Assertions (Milestone 5):**
```python
# ---- SCD2 integrity --------------------------------------------------------
# These four are the whole contract of a Type 2 dimension.

# 1. Exactly ONE current row per CIK. More than one means the 9999-12-31 sentinel
#    was applied to a non-terminal version.
cur = dim_company_scd2.filter("is_current").groupBy("cik").count()
assert cur.filter("count != 1").count() == 0, "SCD2: not exactly one current row per cik"

# 2. NO OVERLAPPING validity ranges. This is the assertion that actually catches a
#    broken `lead`/`date_sub`: a version must start strictly after the previous ended.
w = Window.partitionBy("cik").orderBy("valid_from")
ov = (dim_company_scd2
      .withColumn("prev_to", F.lag("valid_to").over(w))
      .filter(F.col("prev_to").isNotNull() & (F.col("valid_from") <= F.col("prev_to"))))
assert ov.count() == 0, f"SCD2: {ov.count()} overlapping validity ranges"

# 3. No GAPS either — version N+1 opens the day after version N closes.
gaps = (dim_company_scd2
        .withColumn("prev_to", F.lag("valid_to").over(w))
        .filter(F.col("prev_to").isNotNull() &
                (F.col("valid_from") != F.date_add(F.col("prev_to"), 1))))
print("SCD2 gaps (should be 0):", gaps.count())

# 4. The surrogate key is per VERSION and unique across the whole dimension.
assert dim_company_scd2.select("company_sk").distinct().count() == dim_company_scd2.count()
# And it is NOT one per company — if these are equal, you built a Type 1 by accident:
print("versions:", dim_company_scd2.count(),
      "| companies:", dim_company_scd2.select("cik").distinct().count())
# Measured with all six attributes tracked: 9,267 versions over 7,658 companies.
# With only (company_name, sic, sector) tracked it should be substantially lower —
# that difference IS the churn from the volatile attributes, and seeing both numbers
# is the point of the exercise.

# 5. Point-in-time correctness, the reason SCD2 exists. Find a CIK with >1 version
#    and confirm an OLD fact resolves to the OLD attributes:
multi = dim_company_scd2.groupBy("cik").count().filter("count > 1").limit(1).collect()
if multi:
    k = multi[0]["cik"]
    dim_company_scd2.filter(F.col("cik") == k) \
        .select("cik", "company_name", "sic", "sector", "state_hq", "afs",
                "valid_from", "valid_to", "is_current", "version_num") \
        .orderBy("valid_from").show(truncate=False)

# ---- Dimensional integrity -------------------------------------------------

# Every dimension is one row per its declared key:
assert dim_filing.count() == dim_filing.select("adsh").distinct().count()
assert dim_metric.count() == dim_metric.select("metric").distinct().count()
assert dim_date.count() == dim_date.select("date_key").distinct().count()

# dim_date must be DENSE, not a list of observed dates. 1990-01-01..2035-12-31 plus
# the sentinel. If this is ~234 you built a distinct-values list, not a dimension:
print("dim_date rows:", dim_date.count())      # 1990-2035 dense = 16,801 + 1 sentinel

# ---- Surrogate keys only. THIS is the compliance assertion. ----------------
# A Kimball fact references dimensions by surrogate key; a natural key left on the
# fact means `attach_keys` was not applied or did not drop it.
for fname, fdf in [("annual", fact_financials_annual), ("instant", fact_balance_instant)]:
    assert "cik" not in fdf.columns,   f"{fname}: natural key `cik` still on the fact"
    assert "ddate" not in fdf.columns, f"{fname}: natural key `ddate` still on the fact"
    assert "company_sk" in fdf.columns and "date_key" in fdf.columns, \
        f"{fname}: surrogate keys missing — was attach_keys() actually called?"

# ---- Referential integrity: no orphan facts. Kimball's cardinal rule. ------
# A null `company_sk` means the point-in-time range join found no live version for
# that filing date — which points at a gap in the SCD2 validity ranges.
for fname, fdf in [("annual", fact_financials_annual), ("instant", fact_balance_instant)]:
    n_orphan = fdf.filter(F.col("company_sk").isNull()).count()
    assert n_orphan == 0, f"{fname}: {n_orphan} facts matched no company version"
    n_nodate = fdf.filter(F.col("date_key").isNull()).count()
    assert n_nodate == 0, f"{fname}: {n_nodate} facts outside dim_date's range"

# ---- Grain assertions, one per fact table ----------------------------------
assert fact_financials_annual.groupBy("company_sk", "date_key").count().filter("count > 1").count() == 0
assert fact_balance_instant.groupBy("company_sk", "date_key").count().filter("count > 1").count() == 0
# The grain of `fact_metric_long` includes `qtrs` — see the warning in TODO 5.6.
# Asserting on (cik, ddate, metric) alone is the assert that PASSES on the buggy
# window and FAILS (208,390) on the correct one. Include `qtrs`.
assert fact_metric_long.filter("is_latest_for_period") \
         .groupBy("cik", "ddate", "metric", "______") \
         .count().filter("count > 1").count() == 0

# ---- The BI view must not lose anyone. FULL OUTER, not inner. --------------
n_wide = spark.sql("SELECT COUNT(*) c FROM vw_financials_wide").first()["c"]
n_union = (fact_financials_annual.select("company_sk", "date_key")
           .unionByName(fact_balance_instant.select("company_sk", "date_key"))
           .distinct().count())
assert n_wide == n_union, "vw_financials_wide dropped rows — is the join really FULL OUTER?"

# ---- The range join must be a broadcast, not a shuffle ---------------------
# BroadcastNestedLoopJoin is expected and fine here (small dimension). A
# SortMergeJoin or a CartesianProduct on this shape means the broadcast hint did not
# take and the job will crawl.
fact_financials_annual.explain()

# ---- Non-additive guard: prove the warehouse KNOWS eps cannot be summed ----
assert dim_metric.filter("metric = 'eps_diluted'").first()["is_additive"] == False
```

> **Which tables to point each consumer at.** This is the question the whole milestone
> answers, and the answer should be in the README of any warehouse you build:
>
> | Consumer | Table / view | Why |
> |---|---|---|
> | BI dashboards (Power BI, Tableau, Looker) | `vw_financials_wide` + `vw_dim_company_current` | one row per company-period, current attributes, no window functions, no tag knowledge |
> | SQL analysts | the two fact tables + all four dimensions | real star joins, clean grains, `is_amendment` and `liabilities_source` available for caveats |
> | Data science / ML | `fact_metric_long` + `dim_metric` | long format feeds feature pipelines directly; `is_additive` and `is_instant` drive aggregation logic programmatically |
> | Quants / audit | `fact_metric_long` + `dim_filing` | full restatement history via `is_latest_for_period`, traceable to `adsh`, `tag`, `version` |
> | Anything Gold cannot answer | `silver/financial_facts.parquet` | still long, still complete, every tag, FX-normalized |
>
> That last row matters as much as the others. A warehouse that pretends to answer
> everything is one that silently answers some things wrongly. Gold covers 28 measures
> on a consolidated annual grain — 30.9% of consolidated fact rows; segment detail,
> quarterly YTD figures and the other 123,000-plus distinct tags live in Silver, and
> saying so is part of the design.

> **The `qtrs` dimension you have NOT built yet.** Measured on consolidated currency
> facts: `qtrs = 0` 3,188,784 · `qtrs = 4` 2,337,884 · `qtrs = 1` 2,204,154 ·
> `qtrs = 2` 1,242,645 · `qtrs = 3` 739,401. Milestone 5 uses only 0 and 4 — annual.
> The 1/2/3 rows are the quarterly feed, and they carry a trap worth knowing before
> you extend this: in a 10-Q, **income-statement lines appear as both discrete
> (`qtrs = 1`) and year-to-date (`qtrs = 2` or `3`), while cash-flow lines are almost
> always YTD only**. So a naive `qtrs = 1` filter silently drops most quarterly cash
> flow, and a naive `SUM` over mixed `qtrs` double-counts the income statement.
> Extending to quarters means either adding `qtrs` to the fact grain or deriving
> discrete quarters by differencing consecutive YTD values — a `F.lag` over
> (cik, fiscal_year) ordered by `qtrs`. That is the natural next milestone.

#### Star schema ERD — what Milestone 5 leaves on disk

Now the facts reference dimensions by SURROGATE key, and this is the first diagram in
the document where every edge is a real star join. Four conformed dimensions, three
facts at three different grains.

```mermaid
%%{init: {'themeVariables': {
  'primaryColor':'transparent',
  'attributeBackgroundColorOdd':'transparent',
  'attributeBackgroundColorEven':'transparent'
}}}%%
erDiagram
    DIM_DATE {
        int    date_key PK "yyyyMMdd as int. 99991231 = unknown"
        date   calendar_date "NULL only on the sentinel row"
        int    year
        int    quarter
        int    month
        bool   is_month_end
        bool   is_quarter_end "CALENDAR, not fiscal"
        bool   is_calendar_year_end
    }
    DIM_COMPANY_SCD2 {
        bigint company_sk PK "one per VERSION, not per company"
        int    cik "natural key, repeats across versions"
        string company_name "TRACKED — opens a version"
        int    sic "TRACKED — sector/industry ride on it"
        string sector
        string industry
        string afs "TRACKED but VOLATILE — churns"
        string state_hq "TRACKED but VOLATILE — churns"
        date   valid_from "the filing date that opened it"
        date   valid_to "9999-12-31 sentinel, never NULL"
        bool   is_current
        int    version_num
    }
    DIM_FILING {
        bigint filing_sk PK
        string adsh "the natural key an analyst pastes into EDGAR"
        string form
        string form_base
        bool   is_amendment "as-filed vs as-restated, a WHERE clause"
        string filing_regime "US_DOMESTIC/FOREIGN_20F/CANADIAN_40F/US_TRANSITION"
        string accounting_std_filing "NULL on 30 fact-less filings"
        int    filed_date_key FK "-> DIM_DATE"
    }
    DIM_METRIC {
        bigint metric_sk PK
        string metric "the CANONICAL name, not the XBRL tag"
        string statement "INCOME/BALANCE_SHEET/CASH_FLOW/PER_SHARE/SHARE_COUNT"
        bool   is_instant
        bool   is_additive "what stops a BI tool summing EPS"
        string sign_convention
    }
    FACT_FINANCIALS_ANNUAL {
        bigint company_sk FK "-> DIM_COMPANY_SCD2, point-in-time"
        int    date_key FK "-> DIM_DATE"
        double revenue "FLOWS only — qtrs = 4"
        double net_income
        double operating_income
        double operating_cash_flow
    }
    FACT_BALANCE_INSTANT {
        bigint company_sk FK "-> DIM_COMPANY_SCD2"
        int    date_key FK "-> DIM_DATE"
        double assets "INSTANTS only — qtrs = 0"
        double liabilities
        double equity
        double cash
        string liabilities_source
    }
    FACT_METRIC_LONG {
        int    cik "KEPT deliberately — drill-down needs it"
        string ddate
        string metric FK "-> DIM_METRIC"
        string adsh FK "-> DIM_FILING, pastable into EDGAR"
        string tag "the raw XBRL tag behind the number"
        string version
        int    qtrs "PART OF THE GRAIN — 1/2/3/4 differ"
        double value_usd
        double value_native
        string uom_native
        bool   is_latest_for_period "flag, NOT a filter"
    }

    DIM_COMPANY_SCD2 ||--o{ FACT_FINANCIALS_ANNUAL : "company_sk"
    DIM_COMPANY_SCD2 ||--o{ FACT_BALANCE_INSTANT   : "company_sk"
    DIM_DATE         ||--o{ FACT_FINANCIALS_ANNUAL : "date_key"
    DIM_DATE         ||--o{ FACT_BALANCE_INSTANT   : "date_key"
    DIM_DATE         ||--o{ DIM_FILING             : "filed_date_key — an outrigger"
    DIM_METRIC       ||--o{ FACT_METRIC_LONG       : "metric"
    DIM_FILING       ||--o{ FACT_METRIC_LONG       : "adsh"
```

| Table | Rows | Grain |
|---|---|---|
| `gold/dim_date.parquet` | 16,802 | one calendar day 1990–2035, + 1 sentinel |
| `gold/dim_company_scd2.parquet` | 9,267 | one company **version** (7,658 companies) |
| `gold/dim_filing.parquet` | 41,505 | one filing |
| `gold/dim_metric.parquet` | 28 | one canonical measure |
| `gold/fact_financials_annual.parquet` | 24,017 | one (company_sk, date_key) — **flows** |
| `gold/fact_balance_instant.parquet` | 31,411 | one (company_sk, date_key) — **instants** |
| `gold/fact_metric_long.parquet` | 2,335,749 | one (cik, ddate, metric, **qtrs**, version) — see note |

> **Two of these counts were measured after the fact and corrected.** Both are the kind
> of figure this document's own working rule says to check before building on it.
>
> - **`fact_balance_instant` is 31,411, not the 32,047 an earlier draft tabulated.**
>   31,411 is exactly the number of `fact_financials`'s 32,227 rows carrying `assets` or
>   `equity`, which is this table's own filter; the same filter reproduces
>   `fact_financials_annual`'s 24,017 exactly. The 32,047 had no derivation recorded and
>   appears to predate the annual-form filter in TODO 3.4.
> - **`fact_metric_long` is NOT unique on (cik, ddate, metric, qtrs).** It keeps full
>   restatement history — up to 16 versions of one fact — so the version is part of the
>   grain. Filtered to `is_latest_for_period = True` it is exactly unique at 1,470,760
>   rows. Quote the grain with the flag, or quote 1,470,760.
>
> **Do not quote 2,335,749 beside the annual figures above.** This table is the
> all-forms drill-down and is 68.5% sourced from 10-Q filings by design; every other
> row in the table is annual-only. Two populations — one per claim.

What changed versus Gold, and what deliberately did not:

- **`company_sk` is per-version, so the same `cik` has several.** That is the whole
  point: a 2025 fact joins to the company as it was in 2025. `COUNT(DISTINCT
  company_sk)` is therefore NOT a company count — use `cik` for that.
- **The two wide facts are grain-separated**, so neither mixes `qtrs = 0` with
  `qtrs = 4`. `vw_financials_wide` FULL OUTER joins them back for analysts who want
  the Gold shape, which is why it must be FULL and not INNER.
- **`fact_metric_long` keeps `cik`, `ddate` and `adsh` on purpose.** Drill-down is its
  job and a surrogate key cannot be pasted into EDGAR. It is the one table that
  trades strict compliance for usability, and it says so.
- **`qtrs` is part of its grain**, which is why `is_latest_for_period` must partition
  on it — 208,390 cells span more than one duration.

---

### Milestone 6: Performance Engineering Benchmarks (For Your Resume Bullet Points)

**Skills practiced:** `.cache()`, `.persist(StorageLevel.MEMORY_AND_DISK)`, `.is_cached`, `.unpersist()`, `.explain()`, `@udf`, `@pandas_udf`, vectorized NumPy, native `F.when()`.

```python
import time
import numpy as np
import pandas as pd
from pyspark import StorageLevel
from pyspark.sql.functions import udf, pandas_udf

# TODO 4.0: Write `timed_best`, the helper every benchmark below uses.
#
# READ FIRST: notes/clean-data-w-pyspark ch.I -> "Immutability and Lazy
#   Processing" -> "Lazy processing" — you cannot time a transformation,
#   only an action. That is the whole reason this helper exists.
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

# ============================================================================
# BENCHMARK 1: Explicit StructType Schema vs. inferSchema=True on 7 Quarters
# ============================================================================
# TODO 4.1: Time two real ingestions.
# `spark.read.csv(...)` with an explicit schema launches NO Spark job — it only
# builds a logical plan, and returns in milliseconds. `inferSchema=True` launches
# a scan immediately, because it has to read the data to guess the types. Timing
# the two calls as written therefore compares a job against a no-op and reports a
# speedup of several hundred times, which is an artifact of laziness rather than a
# measurement. Add an action to BOTH so each one actually reads all 7 quarters.
#
# READ FIRST: notes/clean-data-w-pyspark ch.III -> "Improve import
#   performance" -> "Schemas" and "Import performance" (wildcards, and why
#   inferSchema costs a second pass).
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

# ============================================================================
# BENCHMARK 2: Raw TSV vs. Parquet Predicate Pushdown & Column Pruning
# ============================================================================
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

# ============================================================================
# BENCHMARK 3: Cold Read vs. Cached DataFrame (.cache / .is_cached / .unpersist)
# ============================================================================
# Benchmark the SILVER fact table, not Gold. Gold's `fact_financials` is one row per
# company-period — tens of thousands of rows — which fits in cache instantly and
# makes the cold/cached ratio meaningless. `silver/financial_facts.parquet` is the
# multi-million-row table in this pipeline, so it is the honest subject here. This is
# a consequence of the Milestone 3 redesign: the wide Gold table is deliberately
# small, which is a feature for analysts and a problem for benchmarks.
gold_df = spark.read.parquet("data/silver/financial_facts.parquet")

# Several million rows will not sit in a default 1 GB heap. With the 4 GB driver from TODO 1.1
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
# READ FIRST: notes/clean-data-w-pyspark ch.III -> "Caching" — all of it,
#   especially "Implementing caching" (cache() is lazy; the first action
#   populates it) and "Disadvantages of caching".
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

# ============================================================================
# BENCHMARK 4: Row-at-a-Time Python @udf vs. @pandas_udf vs. Native F.when()
# ============================================================================
sample_facts = spark.read.parquet("data/silver/financial_facts.parquet").select("adsh", "value")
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
# READ FIRST: notes/clean-data-w-pyspark ch.II -> "User Defined Functions"
#   including "Important caveat — performance", and notes/pyspark-101 ch.II
#   -> "User Defined Functions" -> "pandas UDF" for the vectorised variant.
#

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
# READ FIRST: notes/clean-data-w-pyspark ch.IV -> "Data validation" ->
#   "Finding what failed validation — anti joins" — an exceptAll both ways
#   is the same idea.
#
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

**Sanity Check (Milestone 6):** your absolute times depend on cores, RAM and disk,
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

Once you run Milestone 6, plug your exact numbers into these resume bullets. Quote
only ratios you measured with `timed_best()` (or `best_of()` for Benchmark 4) and can
reproduce on a second run — a number you cannot reproduce is a number you cannot
defend in an interview. Keep the row counts straight: the `num.txt` ingest is ~25.8M
rows across 7 quarters. The Silver fact table lands in the millions after the
currency, consolidated-only and periodic-form filters; the Gold wide table is
deliberately far smaller — one row per company-period, so tens of thousands. Quote
the right one for the right claim: "25.8M ingested" and "28 measures per
company-period" are both true and describe different layers. (25.8M is the raw
`num.txt` line count — 24,674,920 landed in Bronze plus 1,151,682 quarantined =
25,826,602. Say "25.8M ingested", not "25.8M in Bronze".)

Bullet 3 as drafted says "predicate pushdown and column pruning". Benchmark 2 does not
isolate pruning — Spark's CSV reader prunes columns too. Say "columnar Parquet with
predicate pushdown" instead, which is what you actually measured.

* **Bullet 1 (Architecture & Ingestion):**
  > *Architected a 3-tier Medallion Lakehouse (Bronze/Silver/Gold) in PySpark processing **25.8M SEC EDGAR XBRL financial statement records (2025–2026)**; enforced explicit `StructType` schemas over wildcard multi-quarter TSV dumps to eliminate 2-pass schema inference overhead (**X% faster ingestion**) and routed malformed records into a dead-letter quarantine table.*
* **Bullet 2 (Data Modeling & Complex Types):**
  > *Designed a two-table analytics mart (`dim_company`, `fact_financials`) that collapses a 123,350-tag XBRL fact stream into **28 canonical financial measures and 12 derived ratios at one row per company-period**, resolving US-GAAP/IFRS tag collisions by declared precedence and eliminating the 58.2% of source rows that are segment-level detail; implemented with distributed 64-bit surrogate keys (`monotonically_increasing_id`), nested `StructType`/`MapType` metadata, deterministic `Window`/`row_number` resolution of restated filings, and `BroadcastHashJoin` enrichment over 25.8M ingested rows.*
* **Bullet 3 (Performance Engineering):**
  > *Benchmarked Catalyst physical execution plans (`.explain()`), achieving a **X× query speedup** via Parquet predicate pushdown and column pruning over raw TSVs, and reducing transformation latency by **Y%** by replacing row-by-row Python UDFs with native `pyspark.sql.functions` and vectorized Arrow `@pandas_udf`s.*
