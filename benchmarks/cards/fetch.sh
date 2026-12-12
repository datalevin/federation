#!/usr/bin/env bash
# Download the Cards inputs at fixed versions and check them.
#
#   ./fetch.sh [data-dir]          default: benchmarks/cards/.work/data
#
# checksums.sha256 pins every file. With RECORD=1 a missing entry is added
# from the downloaded file instead of failing (first fetch only).
set -euo pipefail
cd "$(dirname "$0")"
DATA=${1:-.work/data}
mkdir -p "$DATA"

fetch() {
  local name=$1 url=$2
  if [[ ! -f "$DATA/$name" ]]; then
    echo "downloading $name"
    curl -fL --retry 3 -o "$DATA/$name.part" "$url"
    mv "$DATA/$name.part" "$DATA/$name"
  fi
  local sum
  sum=$(shasum -a 256 "$DATA/$name" | cut -d' ' -f1)
  local pinned
  pinned=$(awk -v n="$name" '$2 == n {print $1}' checksums.sha256 \
             2>/dev/null || true)
  if [[ -z $pinned ]]; then
    if [[ ${RECORD:-} == 1 ]]; then
      echo "$sum  $name" >> checksums.sha256
      echo "recorded $name"
    else
      echo "no checksum pinned for $name (RECORD=1 records it)" >&2
      exit 1
    fi
  elif [[ $pinned != "$sum" ]]; then
    echo "checksum mismatch for $name: $sum, expected $pinned" >&2
    exit 1
  else
    echo "ok $name"
  fi
}

# IBM TabFormer synthetic credit card transactions (card_transaction.v1.csv).
TABFORMER=https://media.githubusercontent.com/media/IBM/TabFormer/main
fetch transactions.tgz "$TABFORMER/data/credit_card/transactions.tgz"
# ISO 18245 merchant category codes.
fetch mcc_codes.csv \
  https://raw.githubusercontent.com/greggles/mcc-codes/main/mcc_codes.csv
# 2023 US Census Gazetteer ZCTA centroids.
GAZETTEER=https://www2.census.gov/geo/docs/maps-data/data/gazetteer
fetch 2023_Gaz_zcta_national.zip \
  "$GAZETTEER/2023_Gazetteer/2023_Gaz_zcta_national.zip"

if [[ ! -f "$DATA/card_transaction.v1.csv" ]]; then
  tar -xzf "$DATA/transactions.tgz" -C "$DATA"
fi
if [[ ! -f "$DATA/2023_Gaz_zcta_national.txt" ]]; then
  unzip -o -q "$DATA/2023_Gaz_zcta_national.zip" -d "$DATA"
fi
ls -l "$DATA"
