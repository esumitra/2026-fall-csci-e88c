#!/usr/bin/env bash
set -euo pipefail

# Run from the repository root; download only the two required archives.
destination="${1:-data/alibaba/raw}"
mkdir -p "$destination"
cd "$destination"
base="https://aliopentrace.oss-cn-beijing.aliyuncs.com/v2018Traces"

for file in machine_usage machine_meta; do
  curl --fail --location --retry 3 --continue-at - "$base/$file.tar.gz" --output "$file.tar.gz"
done

shasum -a 256 -c <<'CHECKSUMS'
3e6ee87fd204bb85b9e234c5c75a5096580fdabc8f085b224033080090753a7a  machine_usage.tar.gz
b5b1b786b22cd413a3674b8f2ebfb2f02fac991c95df537f363ef2797c8f6d55  machine_meta.tar.gz
CHECKSUMS

# Inspect the members; extract the CSV files only, without replacing existing files.
tar -tzf machine_usage.tar.gz
tar -tzf machine_meta.tar.gz
tar -xzkf machine_usage.tar.gz
tar -xzkf machine_meta.tar.gz
shasum -a 256 machine_usage.tar.gz machine_meta.tar.gz > source-checksums.txt
