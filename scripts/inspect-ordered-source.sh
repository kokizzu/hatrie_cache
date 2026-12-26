#!/bin/sh
set -eu

rg -n -C 12 'ResolveSQLOrderedSource|StreamSQLOrderedSource|SQLOrdered' hat/hatCache hat/hatSql
sed -n '2079,2185p' hat/hatCache/sql_query.go
sed -n '2185,2255p' hat/hatCache/sql_query.go
sed -n '3173,3247p' hat/hatSql/query.go
