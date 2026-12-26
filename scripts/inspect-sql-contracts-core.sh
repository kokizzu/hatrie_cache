#!/bin/sh
set -eu

rg -n -A 18 -B 4 '^type (SourceVersionResolver|SnapshotLocker|SourceResolver|SourceResolverFunc|QueryResult|SQLQueryResult) ' hat/hatSql
rg -n -A 20 -B 4 'SQLSourceVersion|LockSQLSnapshot|source version' hat/hatSql/contracts.go hat/hatSql/query.go hat/hatSql/materialized.go
