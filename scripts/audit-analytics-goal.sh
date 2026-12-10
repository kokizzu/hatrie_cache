#!/usr/bin/env sh
set -eu

printf '%s\n' '=== temporal and retention ==='
grep -R -l -E 'Temporal|Watermark|Session|Interval|Rollup|Retention|AS OF' ./hat --include='*.go' | sort
printf '%s\n' '=== spatial graph sequence ==='
grep -R -l -E 'Geo|Spatial|Graph|Traversal|Sequence|Pattern' ./hat --include='*.go' | sort
printf '%s\n' '=== sketches ==='
grep -R -l -E 'Quantile|TopK|CountMin|HyperLogLog' ./hat --include='*.go' | sort
