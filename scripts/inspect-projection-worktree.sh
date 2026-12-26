#!/bin/sh
set -eu

git status --short
git diff --cached --stat
git diff --cached --name-only
git diff --stat
git diff --check
rg -n 'projection' Makefile make/sql-projection-targets.mk
git diff --cached -- hat/hatSql/materialized.go hat/hatSql/query.go hat/hatSql/projection_selection_test.go
