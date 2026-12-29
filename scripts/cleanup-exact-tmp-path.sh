#!/usr/bin/env bash
set -euo pipefail

mode="${1:-}"
target="${HATRIE_EXACT_TMP_PATH:-}"
plan="${HATRIE_EXACT_TMP_PLAN:-}"
repo_root="$(pwd -P)"

case "$mode" in
  preview|apply|verify) ;;
  *)
    printf 'usage: %s [preview|apply|verify]\n' "$0" >&2
    exit 2
    ;;
esac

if [[ -z "$target" || -z "$plan" || "$target" != /* || "$plan" != /* || "$target" == *$'\n'* || "$plan" == *$'\n'* ]]; then
  printf 'target and plan must be explicit absolute paths\n' >&2
  exit 2
fi

target_parent="$(dirname -- "$target")"
target_name="$(basename -- "$target")"
plan_parent="$(dirname -- "$plan")"
plan_name="$(basename -- "$plan")"
if [[ "$target_parent" != /tmp || "$plan_parent" != /tmp || -z "$target_name" || "$plan_name" != .hatrie-exact-cleanup-plan.* || "$target" == /tmp || "$target" == "$plan" ]]; then
  printf 'target must be a direct child of /tmp and plan must use the .hatrie-exact-cleanup-plan.* prefix\n' >&2
  exit 1
fi
if [[ -L "$target" || -L "$plan" ]]; then
  printf 'refusing a symlink target or plan\n' >&2
  exit 1
fi

is_active_worktree() {
  local entry
  while IFS= read -r entry; do
    [[ "$target" == "$entry" || "$target" == "$entry"/* ]] && return 0
  done < <(git -C "$repo_root" worktree list --porcelain | sed -n 's/^worktree //p')
  return 1
}

has_live_cwd() {
  local cwd resolved
  for cwd in /proc/[0-9]*/cwd; do
    [[ -e "$cwd" ]] || continue
    resolved="$(readlink -f -- "$cwd" 2>/dev/null || true)"
    [[ "$resolved" == "$target" || "$resolved" == "$target"/* ]] && return 0
  done
  return 1
}

validate_target() {
  if [[ ! -e "$target" && ! -L "$target" ]]; then
    printf 'target is missing: %s\n' "$target" >&2
    return 1
  fi
  if [[ -L "$target" || ( ! -d "$target" && ! -f "$target" ) ]]; then
    printf 'target must be a regular file or directory, not a symlink or special file: %s\n' "$target" >&2
    return 1
  fi
  if [[ -d "$target" ]] && find -P "$target" -mindepth 1 \( -type l -o \( ! -type d ! -type f \) \) -print -quit | grep -q .; then
    printf 'target contains a symlink or special file: %s\n' "$target" >&2
    return 1
  fi
  if [[ -e "$target/.git" ]]; then
    printf 'refusing a target containing Git metadata: %s\n' "$target" >&2
    return 1
  fi
  if is_active_worktree; then
    printf 'refusing an active Git worktree path: %s\n' "$target" >&2
    return 1
  fi
  if has_live_cwd; then
    printf 'refusing a path used as a live process working directory: %s\n' "$target" >&2
    return 1
  fi
}

fingerprint_target() {
  local tmp_manifest
  tmp_manifest="$(mktemp /tmp/.hatrie-exact-cleanup-manifest.XXXXXX)"
  trap 'rm -f -- "$tmp_manifest"' RETURN
  if [[ -d "$target" ]]; then
    find -P "$target" -printf '%y %m %s %T@ %P\0' | sort -z > "$tmp_manifest"
    while IFS= read -r -d '' file_path; do
      if [[ -f "$file_path" ]]; then
        printf '%s\0' "$file_path"
        sha256sum -- "$file_path"
      fi
    done < <(find -P "$target" -type f -print0 | sort -z) >> "$tmp_manifest"
  else
    stat -c 'f %a %s %Y %n' -- "$target" > "$tmp_manifest"
    sha256sum -- "$target" >> "$tmp_manifest"
  fi
  sha256sum -- "$tmp_manifest" | cut -d ' ' -f1
}

case "$mode" in
  preview)
    validate_target
    fingerprint="$(fingerprint_target)"
    temp_plan="$(mktemp /tmp/.hatrie-exact-cleanup-plan.XXXXXX)"
    trap 'rm -f -- "$temp_plan"' EXIT
    printf 'version=1\npath=%s\nfingerprint=%s\n' "$target" "$fingerprint" > "$temp_plan"
    chmod 600 "$temp_plan"
    mv -f -- "$temp_plan" "$plan"
    trap - EXIT
    printf 'REMOVE %s\n' "$target"
    printf 'PLAN %s\n' "$plan"
    printf 'FINGERPRINT %s\n' "$fingerprint"
    ;;
  apply)
    [[ -f "$plan" && ! -L "$plan" ]] || { printf 'reviewed plan is missing: %s\n' "$plan" >&2; exit 1; }
    IFS= read -r version < <(sed -n '1p' "$plan")
    IFS= read -r planned_target < <(sed -n '2p' "$plan")
    IFS= read -r planned_fingerprint < <(sed -n '3p' "$plan")
    [[ "$version" == version=1 && "$planned_target" == "path=$target" ]] || { printf 'reviewed plan does not match the requested target\n' >&2; exit 1; }
    validate_target
    current_fingerprint="$(fingerprint_target)"
    [[ "$planned_fingerprint" == "fingerprint=$current_fingerprint" ]] || { printf 'target changed after preview; create and review a new plan\n' >&2; exit 1; }
    rm -rf -- "$target"
    printf 'REMOVED %s\n' "$target"
    ;;
  verify)
    [[ -f "$plan" && ! -L "$plan" ]] || { printf 'reviewed plan is missing: %s\n' "$plan" >&2; exit 1; }
    IFS= read -r version < <(sed -n '1p' "$plan")
    IFS= read -r planned_target < <(sed -n '2p' "$plan")
    [[ "$version" == version=1 && "$planned_target" == "path=$target" ]] || { printf 'reviewed plan does not match the requested target\n' >&2; exit 1; }
    if [[ -e "$target" || -L "$target" ]]; then
      printf 'target still exists after cleanup: %s\n' "$target" >&2
      exit 1
    fi
    rm -f -- "$plan"
    printf 'VERIFIED ABSENT %s\n' "$target"
    ;;
esac
