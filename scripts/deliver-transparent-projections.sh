#!/bin/sh
set -eu

mode="${1:-status}"
case "$mode" in
status)
	git status --short
	git diff --cached --check
	;;
apply)
	git add ADOPTED_QUERY_ENGINE_IDEAS.md BENCHMARK.md TRANSPARENT_PROJECTIONS.md \
		hat/hatSql/materialized.go hat/hatSql/query.go hat/hatSql/projection_selection_test.go \
		scripts/benchmark-sql-projection-selection.sh scripts/format-sql-projection-selection.sh \
		scripts/test-sql-projection-selection.sh scripts/deliver-transparent-projections.sh \
		make/sql-projection-targets.mk scripts/test-deliver-transparent-projections.sh
	index_makefile="$(mktemp "${TMPDIR:-/tmp}/hatrie-transparent-projections-index.XXXXXX")"
	updated_makefile="$(mktemp "${TMPDIR:-/tmp}/hatrie-transparent-projections-updated.XXXXXX")"
	module_file="$(mktemp "${TMPDIR:-/tmp}/hatrie-transparent-projections-module.XXXXXX")"
	trap 'rm -f "$index_makefile" "$updated_makefile" "$module_file"' EXIT
	git show :Makefile > "$index_makefile"
	git show :make/sql-projection-targets.mk > "$module_file"
	rg -q '^include make/sql-projection-targets\.mk$' "$index_makefile" || {
		echo 'Makefile does not include make/sql-projection-targets.mk' >&2
		exit 1
	}
	for target in \
		test-sql-projection-selection \
		benchmark-sql-projection-selection \
		format-sql-projection-selection \
		deliver-transparent-projections \
		commit-transparent-projections \
		push-transparent-projections; do
		rg -q "^${target}:" "$module_file" || {
			printf 'module is missing target %s\n' "$target" >&2
			exit 1
		}
	done
	if ! awk '
		BEGIN {
			targets["test-sql-projection-selection:"] = 1
			targets["benchmark-sql-projection-selection:"] = 1
			targets["format-sql-projection-selection:"] = 1
			targets["deliver-transparent-projections:"] = 1
			targets["commit-transparent-projections:"] = 1
			targets["push-transparent-projections:"] = 1
		}
		{
			if (skip_target) {
				if ($0 ~ /^\t/ || $0 == "") next
				skip_target = 0
			}
			if ($0 in targets) {
				found++
				skip_target = 1
				next
			}
			print
		}
		END {
			if (found != 0 && found != 6) exit 2
		}
	' "$index_makefile" > "$updated_makefile"; then
		echo 'staged Makefile contains only some of the transparent-projection wrappers' >&2
		exit 1
	fi
	if ! cmp -s "$index_makefile" "$updated_makefile"; then
		makefile_mode="$(git ls-files --stage -- Makefile | awk 'NR == 1 { print $1 } END { if (NR != 1) exit 1 }')"
		makefile_oid="$(git hash-object -w "$updated_makefile")"
		git update-index --cacheinfo "$makefile_mode,$makefile_oid,Makefile"
	fi
	git diff --cached --check
	;;
commit)
	git diff --cached --check
	git commit -m 'feat: add opt-in transparent SQL projections'
	;;
push)
	git push origin master
	;;
*)
	echo "usage: $0 {status|apply|commit|push}" >&2
	exit 2
	;;
esac
