#!/usr/bin/env bash
set -euo pipefail

script="$(pwd -P)/scripts/cleanup-hatrie-tmp.sh"
suffix="$$"
root="/tmp/hatrie-cleanup-test-${suffix}-root"
candidate_file="$root/hatrie-checklist-current.abc123"
split_plan_file="$root/hatrie-makefile-split.plan.json"
unrecognized_file="$root/hatrie-user-data"
symlink_candidate="$root/hatrie-checklist-linked.654321"
active_worktree="$root/hatrie-test-active"
active_file="$active_worktree/keep.txt"
worktree_dir="$root/hatrie-cache-worktree-fixture"
worktree_file="$worktree_dir/keep.txt"
plan="$root/hatrie-cleanup-test.plan"

cleanup() {
	rm -rf -- "$root" "$plan"
}
trap cleanup EXIT

mkdir -p "$active_worktree" "$worktree_dir/.git"
touch "$candidate_file" "$split_plan_file" "$unrecognized_file" "$active_file" "$worktree_file"
ln -s "$unrecognized_file" "$symlink_candidate"

HATRIE_TMP_CLEANUP_ROOT="$root" HATRIE_TMP_CLEANUP_PLAN="$plan" HATRIE_TMP_CLEANUP_ACTIVE_WORKTREE="$active_worktree" bash "$script" preview

if ! grep -Fqx "$candidate_file" "$plan"; then
	printf 'expected generated file in cleanup plan: %s\n' "$candidate_file" >&2
	exit 1
fi
if ! grep -Fqx "$split_plan_file" "$plan"; then
	printf 'expected Makefile split plan in cleanup plan: %s\n' "$split_plan_file" >&2
	exit 1
fi
for protected in "$unrecognized_file" "$symlink_candidate" "$active_worktree" "$active_file" "$worktree_dir" "$plan"; do
	if grep -Fqx "$protected" "$plan"; then
		printf 'unexpected protected path in cleanup plan: %s\n' "$protected" >&2
		exit 1
	fi
done
if [ "$(wc -l < "$plan")" -ne 2 ]; then
	printf 'expected exactly two paths in cleanup plan: %s\n' "$plan" >&2
	exit 1
fi
audit_output="$(HATRIE_TMP_CLEANUP_ROOT="$root" HATRIE_TMP_CLEANUP_PLAN="$plan" HATRIE_TMP_CLEANUP_ACTIVE_WORKTREE="$active_worktree" bash "$script" audit)"
if [[ "$audit_output" == *"$plan"* ]]; then
	printf 'audit included its own cleanup plan: %s\n' "$plan" >&2
	exit 1
fi

HATRIE_TMP_CLEANUP_ROOT="$root" HATRIE_TMP_CLEANUP_PLAN="$plan" HATRIE_TMP_CLEANUP_ACTIVE_WORKTREE="$active_worktree" bash "$script" apply
if [ -e "$candidate_file" ] || [ -e "$split_plan_file" ]; then
	printf '%s\n' 'generated cleanup fixture was not removed'
	exit 1
fi
if [ ! -f "$unrecognized_file" ] || [ ! -L "$symlink_candidate" ] || [ ! -f "$active_file" ] || [ ! -f "$worktree_file" ] || [ -e "$plan" ]; then
	printf '%s\n' 'cleanup removed a protected fixture' >&2
	exit 1
fi

printf '%s\n' 'cleanup-hatrie-tmp contract passed'
