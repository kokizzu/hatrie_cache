#!/bin/sh
set -eu

awk 'NR >= 160 && NR <= 270 { print }' hat/hatSql/query.go
rg -n -A 70 -B 12 '^func (ExecuteSQLQuery|ExecuteSQLQueryContext|ExecuteQueryParameters|executeSQLQuery)' hat/hatSql/query.go
awk 'NR >= 1 && NR <= 245 { print }' hat/hatSql/materialized.go
