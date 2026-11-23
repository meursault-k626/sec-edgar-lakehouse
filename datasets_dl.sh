#!/usr/bin/env bash
# -e exit on any error | -u error on undefined variable | -o pipefail fail if ANY
# pipeline stage fails, not just the last. Without this a failed curl passes silently.
set -euo pipefail

mkdir -p data/raw   # -p: create parents, and don't error if it already exists


USER_AGENT="PySparkDataLakehouseProject dev@eg.com" 
BASE_URL="https://www.sec.gov/files/dera/data/financial-statement-data-sets"

# An array. "${QUARTERS[@]}" below expands to every element as a separate word.
QUARTERS=("2025q1" "2025q2" "2025q3" "2025q4" "2026q1" "2026q2" "2026q3")

echo "=== 1. Downloading SEC quarterly XBRL bundles (2025q1 - 2026q3) ==="
for q in "${QUARTERS[@]}"; do          # each pass sets q to one quarter string
    zip_path="data/raw/${q}.zip"
    extract_dir="data/raw/${q}"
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

        # Drop the archive once the extract succeeded
        if [ -s "${extract_dir}/num.txt" ] && [ -s "${extract_dir}/sub.txt" ]; then
            rm -f "$zip_path"          # -f: no error if already gone
        else
            echo "WARNING: ${q} extract looks incomplete — keeping ${zip_path}" >&2
        fi
    fi
done

echo "=== 2. Downloading & normalizing company_tickers.json ==="
TICKERS_RAW="data/raw/company_tickers_raw.json"
TICKERS_LINES="data/raw/company_tickers_lines.json"

if [ ! -f "$TICKERS_RAW" ]; then
    curl -fL -H "User-Agent: ${USER_AGENT}" -o "$TICKERS_RAW" "https://www.sec.gov/files/company_tickers.json"
fi

# flatten ticker json so spark.read.json() can read it directly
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

# Load .env file if present and auto-export variables
if [ -f .env ]; then
    set -a
    # shellcheck disable=SC1091
    source .env
    set +a
fi

FRED_KEY="${FRED_API_KEY:?set FRED_API_KEY in .env or environment before running (free key from FRED)}"
mkdir -p data/raw/fx
mkdir -p data/raw/fx

# 17 series quoted as foreign-per-USD, plus 4 quoted USD-per-unit (EUR/GBP/AUD/NZD)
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
