#!/usr/bin/env bash
set -euo pipefail

repo_dir=$(pwd)
source "$repo_dir/scripts/tt011_restore_benchmark_gate.sh"
tt011_restore_benchmark_host_gate
tmp_dir=$(mktemp -d)
trap 'rm -rf "$tmp_dir"' EXIT
export GOCACHE="$tmp_dir/go-cache"
git archive HEAD | tar -x -C "$tmp_dir"
cp "$repo_dir/hat/hatCache/tt011_restore_benchmark_test.go" "$tmp_dir/hat/hatCache/tt011_restore_benchmark_test.go"
cp "$repo_dir/hat/hatCache/tt011_restore_pit_benchmark_test.go" "$tmp_dir/hat/hatCache/tt011_restore_pit_benchmark_test.go"
cd "$tmp_dir"
go test ./hat/hatCache -run '^$' -bench '^BenchmarkTT011Restore' -benchtime=10x -benchmem -count=5
