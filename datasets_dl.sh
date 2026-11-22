#!/usr/bin/env bash

# failsafe: e(exit on error); u(treat unset variable as error): o (highlight all failures in pipeline)
set -euo pipefail

mkdir -p data/raw

# enters custom user agent
USER_AGENT="PySparkDataLakehouseProject asrulnizamjr@gmail.com"
BASE_URL="https://www.sec.gov/files/dera/data/financial-statement-data-sets"

QUARTERS=("2025q1" "2025q2" "2025q3" "2025q4" "2026q1" "2026q2" "2026q3")

echo "*** 1. Downloading SEC quarterly XBRL bundles (2025q1 - 2026q3) ***"
for q in "${QUARTERS[@]}"; do
    zip_path="data/raw/${q}.zip"
    extract_dir="data/raw/${q}"

    # Only download if the zip isn't already on disk
    if [ ! -f "$zip_path" ]; then
        echo "Downloading ${q}.zip ..."
        # Fetch the zip, failing on HTTP errors and following redirects
        curl -fL -H "User-Agent: ${USER_AGENT}" -o "$zip_path" "${BASE_URL}/${q}.zip"
    fi
    
    # Only extract if the target directory doesn't already exist
    if [ ! -d "$extract_dir" ]; then
        echo "Extracting ${q}.zip -> ${extract_dir}/ ..."
        # Create the extraction directory
        mkdir -p "$extract_dir"
        # Quietly unzip the bundle into it
        unzip -q "$zip_path" -d "$extract_dir"
    fi
done

echo "*** 2. Downloading & normalizing company_tickers.json ***"
TICKERS_RAW="data/raw/company_tickers_raw.json"
TICKERS_LINES="data/raw/company_tickers_lines.json"

if [ ! -f "$TICKERS_RAW" ]; then
    curl -fL -H "User-Agent: ${USER_AGENT}" -o "$TICKERS_RAW" "https://www.sec.gov/files/company_tickers.json"
fi

# flatten SEC json tickers newline-delimited JSON records so spark.read.json() can read it directly:
python3 -c '
import json
with open("data/raw/company_tickers_raw.json", "r", encoding="utf-8") as f:
    data = json.load(f)
with open("data/raw/company_tickers_lines.json", "w", encoding="utf-8") as out:
    for row in data.values():
        out.write(json.dumps(row) + "\n")
print(f"Wrote {len(data)} company ticker records to data/raw/company_tickers_lines.json")
'

echo "*** Raw data ready in data/raw/ ***"
