#!/bin/sh
set -eu

go test ./hat/hatSql -run '^(TestColumnarPackedColumnFullByteParity|TestColumnarPackedColumnRankBoundaries|TestColumnarPackedColumnRejectsMalformedMetadata)$' -count=1
