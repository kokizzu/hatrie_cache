#!/usr/bin/env bash
set -euo pipefail

if [[ ${1:-} == stream ]]; then
    go test ./hat/hatSql -run '^TestSQLPrefixStream' -count=1 -cpu=1 -v
fi

go test ./hat/hatCache -run '^TestSQLText.*Prefix' -count=1
