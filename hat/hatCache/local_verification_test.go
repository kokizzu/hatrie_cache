package hatCache

import (
	"os"
	"strings"
	"testing"
)

func TestLocalVerificationAndHostedWorkflowPolicy(t *testing.T) {
	if _, err := os.Stat(".github/workflows/release.yml"); err != nil {
		t.Fatalf("Stat(.github/workflows/release.yml) error = %v", err)
	}
	if _, err := os.Stat(".github/workflows/ci.yml"); !os.IsNotExist(err) {
		t.Fatalf("push/PR CI workflow must remain disabled, Stat(.github/workflows/ci.yml) error = %v", err)
	}
	makefile, err := os.ReadFile("Makefile")
	if err != nil {
		t.Fatal(err)
	}
	verificationTargets, err := os.ReadFile("make/local-verification-targets.mk")
	if err != nil {
		t.Fatal(err)
	}
	benchmarkModulePaths := []string{
		"make/benchmark-entrypoint-targets.mk",
		"make/benchmark-persistence-targets.mk",
		"make/benchmark-data-structure-targets.mk",
		"make/benchmark-sketch-targets.mk",
		"make/benchmark-comparison-targets.mk",
	}
	var benchmarkTargets strings.Builder
	runner, err := os.ReadFile("make/benchmark-runner-targets.mk")
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range benchmarkModulePaths {
		if !strings.Contains(string(runner), "include "+path) {
			t.Fatalf("benchmark runner is missing include %q", path)
		}
		module, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		benchmarkTargets.Write(module)
	}
	policyTargets, err := os.ReadFile("make/local-verification-policy-targets.mk")
	if err != nil {
		t.Fatal(err)
	}
	for _, token := range []string{
		"include make/benchmark-runner-targets.mk",
		"include make/local-verification-targets.mk",
	} {
		if !strings.Contains(string(makefile), token) {
			t.Fatalf("local Makefile verification missing %q", token)
		}
	}
	for _, token := range []string{
		"verify: verify-local",
		"verify-local: verify-local-contract verify-go verify-c verify-frontend verify-ops verify-benchmark-md-update",
		"./scripts/verify-local.sh",
	} {
		if !strings.Contains(string(verificationTargets), token) {
			t.Fatalf("local verification targets missing %q", token)
		}
	}
	for _, token := range []string{
		"bench-smoke:",
		"./scripts/benchmark-smoke.sh",
		"bench-scalar-native-batch:",
		"benchmark-md:",
		"./scripts/update-benchmark-md.sh",
	} {
		if !strings.Contains(benchmarkTargets.String(), token) {
			t.Fatalf("benchmark Makefile verification missing %q", token)
		}
	}
	for _, token := range []string{
		"verify-github-ci-disabled:",
		"sh ./scripts/verify-github-ci-disabled.sh",
		"test-local-verification:",
		"sh ./scripts/test-local-verification.sh",
		"commit-github-ci-disabled-policy:",
		"sh ./scripts/commit-github-ci-disabled-policy.sh",
	} {
		if !strings.Contains(string(policyTargets), token) {
			t.Fatalf("local verification policy Makefile missing %q", token)
		}
	}
	for _, path := range []string{"scripts/verify-local.sh", "scripts/benchmark-smoke.sh"} {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatalf("Stat(%s) error = %v", path, err)
		}
		if info.Mode()&0o111 == 0 {
			t.Fatalf("%s is not executable", path)
		}
	}
}
