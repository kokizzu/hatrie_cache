#!/usr/bin/env bash
set -eu
HATRIE_SQL_POSTING_TAIL=1 go test -count=1 -v -run '^TestSQLTextPostingTail(Allocations)?$' ./hat/hatCache
