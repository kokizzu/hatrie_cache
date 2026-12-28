#!/bin/sh
set -eu

go test ./hat/hatCache -run '^TestSQLColumnarScanUsesRegexpFilter$'
go test ./hat/hatSql -run '^TestFTS216DictionaryRegexMemo'
