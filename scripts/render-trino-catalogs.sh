#!/usr/bin/env bash
# Render Trino catalog templates into the container catalog directory.
set -euo pipefail

endpoint="${TRINO_S3_ENDPOINT:-${S3_UC_ENDPOINT_URL:-}}"
: "${endpoint:?TRINO_S3_ENDPOINT or S3_UC_ENDPOINT_URL is required}"
template_dir="${TRINO_CATALOG_TEMPLATE_DIR:-/etc/trino/catalog-template}"
catalog_dir="${TRINO_CATALOG_DIR:-/etc/trino/catalog}"
placeholder='${TRINO_S3_ENDPOINT}'

mkdir -p "$catalog_dir"
# Drop the image's built-in catalogs (jmx, memory, tpcds, tpch): serve templates only.
rm -f "$catalog_dir"/*.properties
for template in "$template_dir"/*.properties; do
  [ -e "$template" ] || continue
  name="$(basename "$template")"
  content="$(cat "$template")"
  content="${content//$placeholder/$endpoint}"
  printf '%s\n' "$content" > "$catalog_dir/$name"
done
