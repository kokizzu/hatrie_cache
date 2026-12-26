#!/bin/sh
set -eu

rg -n -C 12 'sqlJSONTypedInt64OrderOrdinals|type sqlJSONIndex|type sqlJSON.*Entry|func \(ht \*HatTrie\) StreamSQLOrderedSource' hat/hatCache/sql_query.go
sed -n '2495,2545p' hat/hatCache/sql_query.go
