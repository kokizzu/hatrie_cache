#!/usr/bin/env bash
set -euo pipefail

cleanup_script="scripts/cleanup-exact-tmp-path.sh"
fixture="$(mktemp -d /tmp/hatrie-cp4822-test.XXXXXX)"
directory_plan="/tmp/.hatrie-exact-cleanup-plan.directory.$$"
file_path="/tmp/hatrie-cp4822-file.$$.log"
file_plan="/tmp/.hatrie-exact-cleanup-plan.file.$$"
link_path="/tmp/hatrie-cp4822-link.$$.log"
link_plan="/tmp/.hatrie-exact-cleanup-plan.link.$$"
changed_path="/tmp/hatrie-cp4822-changed.$$.log"
changed_plan="/tmp/.hatrie-exact-cleanup-plan.changed.$$"
trap 'rm -rf -- "$fixture"; rm -f -- "$directory_plan" "$file_path" "$file_plan" "$link_path" "$link_plan" "$changed_path" "$changed_plan"' EXIT

mkdir -p "$fixture/nested"
printf 'fixture data\n' > "$fixture/nested/value.txt"
HATRIE_EXACT_TMP_PATH="$fixture" HATRIE_EXACT_TMP_PLAN="$directory_plan" bash "$cleanup_script" preview
[[ -d "$fixture" && -s "$directory_plan" ]]
HATRIE_EXACT_TMP_PATH="$fixture" HATRIE_EXACT_TMP_PLAN="$directory_plan" bash "$cleanup_script" apply
[[ ! -e "$fixture" && -e "$directory_plan" ]]
HATRIE_EXACT_TMP_PATH="$fixture" HATRIE_EXACT_TMP_PLAN="$directory_plan" bash "$cleanup_script" verify
[[ ! -e "$directory_plan" ]]

printf 'fixture file\n' > "$file_path"
HATRIE_EXACT_TMP_PATH="$file_path" HATRIE_EXACT_TMP_PLAN="$file_plan" bash "$cleanup_script" preview
HATRIE_EXACT_TMP_PATH="$file_path" HATRIE_EXACT_TMP_PLAN="$file_plan" bash "$cleanup_script" apply
[[ ! -e "$file_path" && -e "$file_plan" ]]
HATRIE_EXACT_TMP_PATH="$file_path" HATRIE_EXACT_TMP_PLAN="$file_plan" bash "$cleanup_script" verify
[[ ! -e "$file_plan" ]]

ln -s /etc/hosts "$link_path"
if HATRIE_EXACT_TMP_PATH="$link_path" HATRIE_EXACT_TMP_PLAN="$link_plan" bash "$cleanup_script" preview; then
	printf 'symlink target unexpectedly passed cleanup validation\n' >&2
	exit 1
fi
if HATRIE_EXACT_TMP_PATH=/etc/hosts HATRIE_EXACT_TMP_PLAN="$link_plan" bash "$cleanup_script" preview; then
	printf 'outside path unexpectedly passed cleanup validation\n' >&2
	exit 1
fi

printf 'before preview\n' > "$changed_path"
HATRIE_EXACT_TMP_PATH="$changed_path" HATRIE_EXACT_TMP_PLAN="$changed_plan" bash "$cleanup_script" preview
printf 'changed after preview\n' >> "$changed_path"
if HATRIE_EXACT_TMP_PATH="$changed_path" HATRIE_EXACT_TMP_PLAN="$changed_plan" bash "$cleanup_script" apply; then
	printf 'changed target unexpectedly passed cleanup validation\n' >&2
	exit 1
fi

printf 'exact temporary cleanup test passed\n'
