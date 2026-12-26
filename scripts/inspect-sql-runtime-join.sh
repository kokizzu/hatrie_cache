#!/bin/sh
set -eu

rg -n -C 10 'type SQLQueryOptions|type SQLSourceResolver|func sqlHashJoinKey|HASH JOIN|hashJoin' hat/hatSql/query.go hat/hatSql/model.go hat/hatSql/*.go
sed -n '168,230p' hat/hatSql/query.go
sed -n '4000,4230p' hat/hatSql/query.go
sed -n '9635,9770p' hat/hatSql/query.go
