#!/usr/bin/env bash
set -euo pipefail

mkdir -p data/raw

# SEC requires a custom User-Agent: "Sample Company Name AdminContact@<domain>.com"
USER_AGENT="PySparkDataLakehouseProject developer@example.com"
BASE_URL="https://www.sec.gov/files/dera/data/financial-statement-data-sets"
QUARTERS=("2025q1" "2025q2" "2025q3" "2025q4" "2026q1" "2026q2" "2026q3")


# START_YEAR=2021
# CURRENT_YEAR=$(date +%Y)
# CURRENT_QUARTER=$(( ($(date +%-m) - 1) / 3 + 1 ))

# # Handle Q1 edge case: if current quarter is 1, max filing quarter is Q4 of the previous year
# if [ "$CURRENT_QUARTER" -eq 1 ]; then
#     MAX_YEAR=$((CURRENT_YEAR - 1))
#     MAX_FILING_QUARTER=4
# else
#     MAX_YEAR=$CURRENT_YEAR
#     MAX_FILING_QUARTER=$((CURRENT_QUARTER - 1))
# fi

# # Initialize an empty Bash array
# QUARTERS=()

# # Loop through each year and quarter
# for (( year=START_YEAR; year<=MAX_YEAR; year++ )); do
#     for q in 1 2 3 4; do
#         # Stop once we pass the max filing quarter in the final year
#         if [ "$year" -eq "$MAX_YEAR" ] && [ "$q" -gt "$MAX_FILING_QUARTER" ]; then
#             break
#         fi
        
#         QUARTERS+=("${year}q${q}")
#     done
# done


echo "*** 1. Downloading SEC quarterly XBRL bundles (2025q1 - 2026q3) ***"
for q in "${QUARTERS[@]}"; do
    zip_path="data/raw/${q}.zip"
    extract_dir="data/raw/${q}"

    # Check the extracted directory for idempotency since zips are deleted post-extraction
    if [ ! -d "$extract_dir" ]; then
        if [ ! -f "$zip_path" ]; then
            echo "Downloading ${q}.zip ..."
            curl -fL -H "User-Agent: ${USER_AGENT}" -o "$zip_path" "${BASE_URL}/${q}.zip"
        fi
        echo "Extracting ${q}.zip -> ${extract_dir}/ ..."
        mkdir -p "$extract_dir"
        unzip -q "$zip_path" -d "$extract_dir"

        # Verify core payload files are non-empty before deleting the archive
        if [ -s "${extract_dir}/num.txt" ] && [ -s "${extract_dir}/sub.txt" ]; then
            rm -f "$zip_path"
        else
            echo "WARNING: ${q} extract looks incomplete — keeping ${zip_path}" >&2
        fi
    fi
done

echo "*** 2. Downloading & normalizing company_tickers.json ***"
TICKERS_RAW="data/raw/company_tickers_raw.json"

if [ ! -f "$TICKERS_RAW" ]; then
    curl -fL -H "User-Agent: ${USER_AGENT}" -o "$TICKERS_RAW" "https://www.sec.gov/files/company_tickers.json"
fi

# Convert SEC's index-keyed JSON object into newline-delimited JSON for Spark
python3 -c '
import json
with open("data/raw/company_tickers_raw.json", "r", encoding="utf-8") as f:
    data = json.load(f)
with open("data/raw/company_tickers_lines.json", "w", encoding="utf-8") as out:
    for row in data.values():
        out.write(json.dumps(row) + "\n")
print(f"Wrote {len(data)} company ticker records to data/raw/company_tickers_lines.json")
'

echo "*** 3. Downloading FRED daily FX series ***"
# Requires FRED_API_KEY in environment (https://fredaccount.stlouisfed.org/apikeys)
if [ -f .env ]; then
    set -a
    source .env
    set +a
fi
FRED_KEY="${FRED_API_KEY:?set FRED_API_KEY before running}"
mkdir -p data/raw/fx

# 17 foreign-per-USD series + 4 USD-per-unit series (EUR/GBP/AUD/NZD, inverted at load)
FX_SERIES=(DEXJPUS DEXCHUS DEXCAUS DEXBZUS DEXSIUS DEXHKUS DEXMXUS DEXKOUS \
           DEXMAUS DEXSZUS DEXTAUS DEXINUS DEXTHUS DEXSDUS DEXNOUS DEXDNUS \
           DEXSFUS DEXUSEU DEXUSUK DEXUSAL DEXUSNZ)

for sid in "${FX_SERIES[@]}"; do
    out="data/raw/fx/${sid}.json"
    if [ ! -f "$out" ]; then
        echo "Downloading ${sid} ..."
        # Start in 2020-01-01 to cover 2-year 10-K restatements + 12-month trailing averages
        curl -fL -o "$out" "https://api.stlouisfed.org/fred/series/observations?series_id=${sid}&api_key=${FRED_KEY}&file_type=json&observation_start=2015-01-01"
    fi
done

echo "*** Done! Raw data ready in data/raw/ ***"

SIC_HTML="data/raw/sic_code_list.html"

if [ ! -f "$SIC_HTML" ]; then
    curl -fL -H "User-Agent: ${USER_AGENT}" -o "$SIC_HTML" \
        "https://www.sec.gov/search-filings/standard-industrial-classification-sic-code-list"
fi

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