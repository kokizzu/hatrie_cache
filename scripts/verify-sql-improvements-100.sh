#!/usr/bin/env sh
set -eu

report=SQL_IMPROVEMENTS_100.md

if [ ! -f "$report" ]; then
	printf '%s\n' "missing $report" >&2
	exit 1
fi

count=$(grep -E '^[0-9]+\. `P[0-2]` ' "$report" | wc -l | tr -d ' ')
if [ "$count" -ne 100 ]; then
	printf '%s\n' "expected 100 numbered improvement candidates, found $count" >&2
	exit 1
fi

for heading in \
	'## Goal' \
	'## Columnar And Expression Execution' \
	'## Source Decode, Representation, And Memory' \
	'## Indexes, Predicate Pushdown, And Partitions' \
	'## Joins And Subqueries' \
	'## Sort, Group, Distinct, Windows, And Spill' \
	'## First Measured Batch'
do
	if ! grep -F -q "$heading" "$report"; then
		printf '%s\n' "missing heading: $heading" >&2
		exit 1
	fi
done

printf '%s\n' "verified $report: 100 categorized improvement candidates"
