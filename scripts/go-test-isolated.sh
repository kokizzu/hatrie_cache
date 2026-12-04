#!/usr/bin/env bash
set -euo pipefail

test_package="${GO_TEST_PACKAGE:-}"
test_packages_input="${GO_TEST_PACKAGES:-}"
test_log="${GO_TEST_LOG:?GO_TEST_LOG is required}"
test_mode="${GO_TEST_MODE:-test}"
scratch_prefix="${GO_TEST_SCRATCH_PREFIX:-hatrie-go-test-values}"
test_cpu="${GO_TEST_CPU:-}"
cpu_args=()
if [[ -n "$test_cpu" ]]; then
  if [[ ! "$test_cpu" =~ ^[0-9]+(,[0-9]+)*$ ]]; then
    echo "invalid GO_TEST_CPU: $test_cpu" >&2
    exit 2
  fi
  cpu_args=(-cpu "$test_cpu")
fi
benchmem_args=()
if [[ "${GO_TEST_BENCHMEM:-0}" == "1" ]]; then
  benchmem_args=(-benchmem)
fi

if [[ -n "$test_package" && -n "$test_packages_input" ]]; then
  echo "set only one of GO_TEST_PACKAGE or GO_TEST_PACKAGES" >&2
  exit 2
fi
if [[ -n "$test_packages_input" ]]; then
  read -r -a test_packages <<< "$test_packages_input"
elif [[ -n "$test_package" ]]; then
  test_packages=("$test_package")
else
  echo "GO_TEST_PACKAGE or GO_TEST_PACKAGES is required" >&2
  exit 2
fi
for package in "${test_packages[@]}"; do
  if [[ ! "$package" =~ ^(\./)?[A-Za-z0-9_.-]+(/[A-Za-z0-9_.-]+)*$ ]]; then
    echo "invalid Go test package: $package" >&2
    exit 2
  fi
done
if [[ ${#test_packages[@]} -eq 0 ]]; then
  echo "at least one Go test package is required" >&2
  exit 2
fi

if [[ ! "$scratch_prefix" =~ ^[A-Za-z0-9_.-]+$ ]]; then
  echo "invalid scratch prefix: $scratch_prefix" >&2
  exit 2
fi
if [[ "$test_log" = /* || "$test_log" = *..* ]]; then
  echo "GO_TEST_LOG must be a safe repository-relative path" >&2
  exit 2
fi
if [[ -e "$test_log" ]]; then
  echo "refusing to overwrite durable test log: $test_log" >&2
  exit 2
fi

mkdir -p "$(dirname "$test_log")"
scratch_dir="$(mktemp -d "/tmp/${scratch_prefix}.XXXXXX")"
cleanup() {
  if [[ -n "${scratch_dir:-}" && -d "$scratch_dir" ]]; then
    rm -rf -- "$scratch_dir"
  fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

export TMPDIR="$scratch_dir/tmp"
export GOTMPDIR="$scratch_dir/go-tmp"
export GOCACHE="$scratch_dir/go-cache"
mkdir -p "$TMPDIR" "$GOTMPDIR" "$GOCACHE"

set +e
case "$test_mode" in
  test)
    if [[ -n "${GO_TEST_RUN:-}" ]]; then
      go test -count=1 -run "$GO_TEST_RUN" "${test_packages[@]}" >"$scratch_dir/output.log" 2>&1
    else
      go test -count=1 "${test_packages[@]}" >"$scratch_dir/output.log" 2>&1
    fi
    result=$?
    ;;
  race)
    go test -race -count=1 -run "${GO_TEST_RUN:-.}" "${test_packages[@]}" >"$scratch_dir/output.log" 2>&1
    result=$?
    ;;
  benchmark)
    go test -run '^$' -bench "${GO_TEST_BENCH:?GO_TEST_BENCH is required}" \
      -benchtime "${GO_TEST_BENCHTIME:-500ms}" -count "${GO_TEST_COUNT:-7}" \
      "${benchmem_args[@]}" "${cpu_args[@]}" "${test_packages[@]}" >"$scratch_dir/output.log" 2>&1
    result=$?
    ;;
  vet)
    go vet "${test_packages[@]}" >"$scratch_dir/output.log" 2>&1
    result=$?
    ;;
  *)
    echo "unsupported GO_TEST_MODE: $test_mode" >&2
    exit 2
    ;;
esac
set -e

cp -- "$scratch_dir/output.log" "$test_log"
echo "evidence_log=$test_log"
cat -- "$test_log"
echo "test_exit_code=$result"
scratch_path="$scratch_dir"
cleanup
scratch_dir=""
if [[ -e "$scratch_path" ]]; then
  echo "scratch_removed=false"
  exit 1
fi
echo "scratch_removed=true"
exit "$result"
