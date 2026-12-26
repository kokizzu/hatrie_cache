#!/bin/sh
set -eu
rg -n -C 3 'T042|T-042' INSPIRATION.md BENCHMARK.md
rg -n 'func .*Replay' hat/hatCache --glob '*journal*.go'
