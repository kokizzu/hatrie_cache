#!/usr/bin/env sh
set -eu

fail() {
	echo "verify-local: $*" >&2
	exit 1
}

require_file() {
	path=$1
	[ -f "$path" ] || fail "missing $path"
}

require_executable() {
	path=$1
	[ -x "$path" ] || fail "$path is not executable"
}

require_pattern() {
	path=$1
	pattern=$2
	message=$3
	grep -Eq "$pattern" "$path" || fail "$message"
}

[ ! -e .github/workflows/ci.yml ] || fail "GitHub Actions workflow must remain removed"
require_file Makefile
require_file deploy/hatrie-cache.json
require_executable scripts/check-config.sh
require_executable scripts/docker-build.sh
require_executable scripts/benchmark-smoke.sh
require_executable scripts/benchmark-scalar-native-batch.sh
require_executable scripts/update-benchmark-md.sh
require_executable scripts/verify-benchmark-md-update.sh
require_executable scripts/verify-local.sh
require_file make/benchmark-runner-targets.mk
require_file make/benchmark-entrypoint-targets.mk
require_file make/benchmark-persistence-targets.mk
require_file make/benchmark-data-structure-targets.mk
require_file make/benchmark-sketch-targets.mk
require_file make/benchmark-comparison-targets.mk
require_file make/local-verification-targets.mk

require_pattern make/local-verification-targets.mk '^[[:space:]]*verify:[[:space:]]+verify-local' "local verification module must route verify through verify-local"
require_pattern make/local-verification-targets.mk '^[[:space:]]*verify-local:' "local verification module is missing verify-local target"
require_pattern make/local-verification-targets.mk '^[[:space:]]*verify-local-contract:' "local verification module is missing verify-local-contract target"
require_pattern Makefile '^[[:space:]]*include make/benchmark-runner-targets\.mk$' "Makefile is missing benchmark-runner targets include"
require_pattern Makefile '^[[:space:]]*include make/local-verification-targets\.mk$' "Makefile is missing local-verification targets include"
require_pattern make/benchmark-runner-targets.mk '^[[:space:]]*include make/benchmark-comparison-targets\.mk$' "benchmark runner module is missing comparison targets include"
require_pattern make/benchmark-comparison-targets.mk '^[[:space:]]*bench-smoke:' "benchmark comparison module is missing bench-smoke target"
require_pattern make/benchmark-data-structure-targets.mk '^[[:space:]]*bench-scalar-native-batch:' "benchmark data-structure module is missing scalar native batch target"
require_pattern make/benchmark-comparison-targets.mk '^[[:space:]]*benchmark-md:' "benchmark comparison module is missing benchmark-md target"
require_pattern make/local-verification-targets.mk '^[[:space:]]*verify-benchmark-md-update:' "local-verification module is missing benchmark md update verifier target"

CONFIG_PATH=deploy/hatrie-cache.json ./scripts/check-config.sh >/dev/null
./scripts/check-config.sh \
	-monitoring-server \
	-monitoring-addr 127.0.0.1:0 \
	-monitoring-web-dir "" \
	-node-id node-a \
	-topology-path deploy/topology/sharded.json \
	-replication=true \
	-replication-mode command \
	-enforce-leader-writes=true \
	-grpc-addr 127.0.0.1:0 >/dev/null

if [ "${VERIFY_LOCAL_DOCKER_COMPOSE:-0}" = "1" ]; then
	MONITORING_AUTH_TOKEN=local docker compose -f deploy/docker-compose.production.yml config >/dev/null
fi

echo "verify-local: ok"
