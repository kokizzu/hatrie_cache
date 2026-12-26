#!/bin/sh
set -eu

sed -n '4335,4435p' hat/hatSql/query.go
rg -n -C 8 'OrderedStreamSourceResolver|StreamSQLOrdered|OrderedSourceResolver|ResolveSQLOrdered|after' hat/hatSql
rg -n 'query :=|ORDER BY' hat/hatSql/keyset_pagination_test.go
