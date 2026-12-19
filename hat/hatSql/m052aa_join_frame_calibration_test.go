package hatSql

import (
	"runtime"
	"testing"
)

func TestM052AAJoinFramePinnedHarnessFixture(t *testing.T) {
	schedule := m052aaJoinFrameScheduleConfig()
	if schedule.pairSamples != 16 {
		t.Fatalf("pair samples = %d, want 16", schedule.pairSamples)
	}
	if schedule.passes != 256 {
		t.Fatalf("passes = %d, want 256", schedule.passes)
	}
	if schedule.leftCount != 4096 || schedule.rightCount != 256 || schedule.keyCount != 128 {
		t.Fatalf("fixture shape = %d left / %d right / %d keys, want 4096 / 256 / 128", schedule.leftCount, schedule.rightCount, schedule.keyCount)
	}
	pairs := m052aaJoinFrameBenchmarkPairs()
	if len(pairs) != 8192 {
		t.Fatalf("matching row envelopes = %d, want 8192", len(pairs))
	}
	if got := sqlField(pairs[0].left, "l", "id"); got != int64(0) {
		t.Fatalf("first left id = %#v, want 0", got)
	}
	if got := sqlField(pairs[0].right, "r", "value"); got != int64(0) {
		t.Fatalf("first right value = %#v, want 0", got)
	}
	last := pairs[len(pairs)-1]
	if got := sqlField(last.left, "l", "id"); got != int64(4095) {
		t.Fatalf("last left id = %#v, want 4095", got)
	}
	if got := sqlField(last.right, "r", "value"); got != int64(255) {
		t.Fatalf("last right value = %#v, want 255", got)
	}
}

func TestM052AAJoinFramePinnedHarnessHostGate(t *testing.T) {
	sample, failures, err := m052aaInspectPinnedHostGate("7.99 7.99 7.99 8/100 1", 32)
	if err != nil {
		t.Fatalf("inspect eligible sample: %v", err)
	}
	if len(failures) != 0 || sample.runnable != 8 {
		t.Fatalf("eligible sample = %#v failures=%v, want runnable=8 and no failures", sample, failures)
	}

	cases := []struct {
		name  string
		load  string
		cpus  int
		field string
	}{
		{name: "load1 boundary", load: "8 1 1 1/100 1", cpus: 32, field: "load1"},
		{name: "load5 boundary", load: "1 8 1 1/100 1", cpus: 32, field: "load5"},
		{name: "load15 boundary", load: "1 1 8 1/100 1", cpus: 32, field: "load15"},
		{name: "runnable boundary", load: "1 1 1 9/100 1", cpus: 32, field: "runnable"},
		{name: "cpu count", load: "1 1 1 1/100 1", cpus: 31, field: "cpus"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			_, failures, err := m052aaInspectPinnedHostGate(testCase.load, testCase.cpus)
			if err != nil {
				t.Fatalf("inspect sample: %v", err)
			}
			if !m052aaHasGateFailure(failures, testCase.field) {
				t.Fatalf("failures = %v, want %q", failures, testCase.field)
			}
		})
	}

	if _, _, err := m052aaInspectPinnedHostGate("bad loadavg", 32); err == nil {
		t.Fatal("malformed loadavg unexpectedly passed")
	}
	for _, invalid := range []string{
		"NaN 1 1 1/100 1",
		"-1 1 1 1/100 1",
		"1 1 1 9/8 1",
	} {
		if _, _, err := m052aaInspectPinnedHostGate(invalid, 32); err == nil {
			t.Fatalf("invalid host sample %q unexpectedly passed", invalid)
		}
	}
}

func TestM052AAJoinFramePinnedHarnessResourceNoiseLimit(t *testing.T) {
	if !m052aaPinnedResourceCounterWithinTolerance(1_000_000, 1_000_099) {
		t.Fatal("0.0099% counter difference should fit the registered 0.01% tolerance")
	}
	if m052aaPinnedResourceCounterWithinTolerance(1_000_000, 1_000_101) {
		t.Fatal("0.0101% counter difference should exceed the registered tolerance")
	}
	if !m052aaPinnedResourceCounterWithinTolerance(0, 0) {
		t.Fatal("equal zero counters should fit the tolerance")
	}
	if m052aaPinnedResourceCounterWithinTolerance(0, 1) {
		t.Fatal("a nonzero difference from zero should exceed the tolerance")
	}
}

func TestM052AAJoinFramePinnedHarnessTimingGateMath(t *testing.T) {
	if spread := m052aaRelativeSpread([]float64{100, 104}); spread > 0.05 {
		t.Fatalf("4%% spread = %.4f, want at most 5%%", spread)
	}
	if spread := m052aaRelativeSpread([]float64{100, 106}); spread <= 0.05 {
		t.Fatalf("6%% spread = %.4f, want more than 5%%", spread)
	}
	if spread := m052aaRelativeSpread([]float64{0, 1}); spread <= 0.05 {
		t.Fatalf("zero duration spread = %.4f, want non-finite failure", spread)
	}
	if got := m052aaMedian([]float64{9, 1, 3}); got != 3 {
		t.Fatalf("odd median = %v, want 3", got)
	}
	if got := m052aaMedian([]float64{9, 1, 3, 5}); got != 4 {
		t.Fatalf("even median = %v, want 4", got)
	}
	if !m052aaCounterGainExceedsTolerance(1_000_000, 999_899) {
		t.Fatal("0.0101%% resource improvement should exceed the 0.01%% threshold")
	}
	if m052aaCounterGainExceedsTolerance(1_000_000, 999_900) {
		t.Fatal("exactly 0.01%% resource improvement should not exceed the threshold")
	}
}

func TestM052AAJoinFramePinnedHarnessConcurrentRunnerDetection(t *testing.T) {
	ancestors := map[int]struct{}{41: {}}
	cases := []struct {
		name string
		pid  int
		args []string
		cwd  string
		want bool
	}{
		{
			name: "go test from package subdirectory",
			pid:  42,
			args: []string{"/usr/local/go/bin/go", "test", "./hat/hatSql"},
			cwd:  "/repo/hat/hatSql",
			want: true,
		},
		{
			name: "isolated runner in checkout",
			pid:  43,
			args: []string{"python3", "/repo/scripts/optimization_go_test_runner.py"},
			cwd:  "/repo",
			want: true,
		},
		{
			name: "go test binary in checkout",
			pid:  44,
			args: []string{"/tmp/go-build123/b001/hatSql.test", "-test.run=TestX"},
			cwd:  "/repo/hat/hatSql",
			want: true,
		},
		{
			name: "unrelated checkout",
			pid:  45,
			args: []string{"/usr/local/go/bin/go", "test", "./..."},
			cwd:  "/other",
			want: false,
		},
		{
			name: "non-test Go command",
			pid:  46,
			args: []string{"/usr/local/go/bin/go", "build", "./..."},
			cwd:  "/repo",
			want: false,
		},
		{
			name: "current runner ancestor",
			pid:  41,
			args: []string{"/usr/local/go/bin/go", "test", "./..."},
			cwd:  "/repo",
			want: false,
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			got := m052aaIsConcurrentGoTestProcess(testCase.pid, testCase.args, testCase.cwd, "/repo", ancestors)
			if got != testCase.want {
				t.Fatalf("concurrent process detection = %t, want %t", got, testCase.want)
			}
		})
	}
}

func TestM052AAJoinFramePinnedHarnessLiveProcessScan(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("/proc process scanning is available only on Linux")
	}
	checkoutRoot, err := m052aaFindCheckoutRoot()
	if err != nil {
		t.Fatalf("locate checkout: %v", err)
	}
	concurrentPIDs, err := m052aaFindConcurrentGoTestProcesses(checkoutRoot)
	if err != nil {
		t.Fatalf("scan same-checkout Go test processes: %v", err)
	}
	if len(concurrentPIDs) != 0 {
		t.Fatalf("same-checkout Go test process scan included a concurrent PID: %v", concurrentPIDs)
	}
}
