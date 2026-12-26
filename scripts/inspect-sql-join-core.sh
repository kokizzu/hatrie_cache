#!/bin/sh
set -eu

awk 'NR >= 9150 && NR <= 9780 { print }' hat/hatSql/query.go
awk 'NR >= 10510 && NR <= 10570 { print }' hat/hatSql/query.go
rg -n -A 90 -B 8 '^type (sqlQuery|sqlJoin|sqlSource|sqlExecRow) struct' hat/hatSql
rg -n -A 360 -B 8 '^func executeSQLReorderedInnerHashJoins' hat/hatSql/query.go
