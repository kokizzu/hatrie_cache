#!/bin/sh
set -eu

printf '%s\n' '== checklist counts =='
awk '
/^[-*] \[[ x-]\]/ {
  if ($0 ~ /C[0-9][0-9][0-9]/) c++
  if ($0 ~ /M[0-9][0-9][0-9]/) m++
  if ($0 ~ /T[0-9][0-9][0-9]/) t++
  if ($0 ~ /\[x\]/) done++
  if ($0 ~ /\[ \]/) open++
  if ($0 ~ /\[-\]/) deferred++
}
END {
  printf "C entries: %d\nM entries: %d\nT entries: %d\nDone: %d\nOpen: %d\nDeferred: %d\n", c, m, t, done, open, deferred
}' INSPIRATION.md

printf '%s\n' '== current entries =='
rg -n '^[-*] \[[ x-]\] (C|M|T)[0-9][0-9][0-9]' INSPIRATION.md

printf '%s\n' '== new backlog counts =='
awk '
BEGIN { FS = "|" }
/^This file tracks [0-9]+ candidate rows / {
  candidate_rows_expected = $0
  sub(/^This file tracks /, "", candidate_rows_expected)
  sub(/ candidate rows.*/, "", candidate_rows_expected)
  candidate_rows_expected += 0
}
/^## ClickHouse \([0-9]+ candidates\)$/ {
  section = "clickhouse"
  heading = $0
  sub(/^.*\(/, "", heading)
  sub(/ candidates\)$/, "", heading)
  clickhouse_expected = heading + 0
  next
}
/^## Materialize \([0-9]+ candidates\)$/ {
  section = "materialize"
  heading = $0
  sub(/^.*\(/, "", heading)
  sub(/ candidates\)$/, "", heading)
  materialize_expected = heading + 0
  next
}
/^## Tarantool \([0-9]+ candidates\)$/ {
  section = "tarantool"
  heading = $0
  sub(/^.*\(/, "", heading)
  sub(/ candidates\)$/, "", heading)
  tarantool_expected = heading + 0
  next
}
/^\| CH-[0-9][0-9] \|/ && section == "clickhouse" {
  clickhouse++
  id = $2
  gsub(/[[:space:]]/, "", id)
  if (++seen[id] > 1) duplicate_ids++
}
/^\| MZ-[0-9][0-9] \|/ && section == "materialize" {
  materialize++
  id = $2
  gsub(/[[:space:]]/, "", id)
  if (++seen[id] > 1) duplicate_ids++
}
/^\| TR-[0-9][0-9][a-z]? \|/ && section == "tarantool" {
  id = $2
  gsub(/[[:space:]]/, "", id)
  if (++seen[id] > 1) duplicate_ids++
  if (id ~ /[a-z]$/) {
    tarantool_lettered++
  } else {
    tarantool++
  }
}
END {
  total_rows = clickhouse + materialize + tarantool + tarantool_lettered
  printf "ClickHouse candidate rows: %d (heading: %d)\nMaterialize candidate rows: %d (heading: %d)\nTarantool numbered candidate rows: %d (heading: %d)\nTarantool lettered variants: %d\nTotal candidate rows: %d (header: %d)\n", clickhouse, clickhouse_expected, materialize, materialize_expected, tarantool, tarantool_expected, tarantool_lettered, total_rows, candidate_rows_expected
  printf "Duplicate candidate IDs: %d\n", duplicate_ids
  if (clickhouse != clickhouse_expected || materialize != materialize_expected || tarantool != tarantool_expected || tarantool_lettered != 4 || total_rows != candidate_rows_expected || duplicate_ids != 0) exit 1
}' INSPIRATION_BACKLOG.md
