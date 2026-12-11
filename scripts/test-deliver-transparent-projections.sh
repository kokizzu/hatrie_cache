#!/usr/bin/env bash
set -euo pipefail

repo_root=$(git rev-parse --show-toplevel)
scratch_root=$(mktemp -d "${TMPDIR:-/tmp}/hatrie-transparent-projections-delivery-test.XXXXXX")
cleanup() {
	if [[ -n "${scratch_root:-}" && -d "$scratch_root" ]]; then
		rm -rf -- "$scratch_root"
	fi
}
trap cleanup EXIT

original_objects=$(git rev-parse --git-path objects)
if [[ "$original_objects" != /* ]]; then
	original_objects="$repo_root/$original_objects"
fi
export GIT_INDEX_FILE="$scratch_root/index"
export GIT_OBJECT_DIRECTORY="$scratch_root/objects"
export GIT_ALTERNATE_OBJECT_DIRECTORIES="$original_objects"
export TMPDIR="$scratch_root"
mkdir -p "$GIT_OBJECT_DIRECTORY"

git read-tree HEAD
git show :Makefile > "$scratch_root/staged-with-user-edit.mk"
printf '\n%s\n' '# isolated-user-staged-marker' >> "$scratch_root/staged-with-user-edit.mk"
marker_oid=$(git hash-object -w "$scratch_root/staged-with-user-edit.mk")
git update-index --cacheinfo "100644,$marker_oid,Makefile"
make -s --no-print-directory deliver-transparent-projections GIT_INDEX_FILE="$GIT_INDEX_FILE"
git show :Makefile > "$scratch_root/staged.mk"

if ! rg -q '^include make/sql-projection-targets\.mk$' "$scratch_root/staged.mk"; then
	printf '%s\n' 'transparent projections delivery removed the SQL target module include' >&2
	exit 1
fi
if ! rg -q '^# isolated-user-staged-marker$' "$scratch_root/staged.mk"; then
	printf '%s\n' 'transparent projections delivery overwrote a pre-existing staged Makefile edit' >&2
	diff -u "$scratch_root/staged-with-user-edit.mk" "$scratch_root/staged.mk" >&2 || true
	exit 1
fi
for target in \
	test-sql-projection-selection \
	benchmark-sql-projection-selection \
	format-sql-projection-selection \
	deliver-transparent-projections \
	commit-transparent-projections \
	push-transparent-projections; do
	if rg -q "^${target}:" "$scratch_root/staged.mk"; then
		printf 'root Makefile still defines moved target %s\n' "$target" >&2
		exit 1
	fi
done

git show :make/sql-projection-targets.mk > "$scratch_root/staged-targets.mk"
for target in \
	test-sql-projection-selection \
	benchmark-sql-projection-selection \
	format-sql-projection-selection \
	deliver-transparent-projections \
	commit-transparent-projections \
	push-transparent-projections; do
	rg -q "^${target}:" "$scratch_root/staged-targets.mk"
done
if rg -Fq '\t' "$scratch_root/staged-targets.mk"; then
	printf '%s\n' 'transparent projections module contains a literal backslash-t recipe prefix' >&2
	exit 1
fi
git show :scripts/test-deliver-transparent-projections.sh > /dev/null
git show :scripts/deliver-transparent-projections.sh > "$scratch_root/staged-delivery.sh"
if ! rg -q 'make/sql-projection-targets\.mk' "$scratch_root/staged-delivery.sh" ||
	! rg -q 'test-deliver-transparent-projections\.sh' "$scratch_root/staged-delivery.sh"; then
	printf '%s\n' 'transparent projections delivery omitted the module or regression test from its staged paths' >&2
	exit 1
fi
git diff --cached --check

printf '%s\n' 'transparent projections delivery preserved staged Makefile edits and staged all workflow targets'
cleanup
trap - EXIT
if [[ -e "$scratch_root" ]]; then
	printf 'scratch_removed=false path=%s\n' "$scratch_root" >&2
	exit 1
fi
scratch_root=
printf '%s\n' 'scratch_removed=true'
