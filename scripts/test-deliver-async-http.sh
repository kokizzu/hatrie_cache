#!/usr/bin/env bash
set -euo pipefail

repo_root=$(git rev-parse --show-toplevel)
scratch_root=$(mktemp -d "${TMPDIR:-/tmp}/hatrie-async-http-delivery-test.XXXXXX")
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
make -s --no-print-directory deliver-async-http GIT_INDEX_FILE="$GIT_INDEX_FILE"
make -s --no-print-directory check-async-http-stage GIT_INDEX_FILE="$GIT_INDEX_FILE"
git show HEAD:Makefile > "$scratch_root/head.mk"
git show :Makefile > "$scratch_root/staged.mk"
if ! cmp -s "$scratch_root/head.mk" "$scratch_root/staged.mk"; then
	printf '%s\n' 'async HTTP delivery rewrote the root Makefile instead of using its included target module' >&2
	diff -u "$scratch_root/head.mk" "$scratch_root/staged.mk" >&2 || true
	exit 1
fi

printf '%s\n' 'async HTTP delivery preserved the module include without duplicating root targets'
cleanup
trap - EXIT
if [[ -e "$scratch_root" ]]; then
	printf 'scratch_removed=false path=%s\n' "$scratch_root" >&2
	exit 1
fi
scratch_root=
printf '%s\n' 'scratch_removed=true'
