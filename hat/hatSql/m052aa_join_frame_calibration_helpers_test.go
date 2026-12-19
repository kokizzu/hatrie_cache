package hatSql

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

type m052aaJoinFrameSchedule struct {
	pairSamples int
	passes      int
	leftCount   int
	rightCount  int
	keyCount    int
}

type m052aaJoinFramePair struct {
	left  sqlExecRow
	right sqlExecRow
}

type m052aaPinnedHostSample struct {
	load1    float64
	load5    float64
	load15   float64
	runnable int
	cpus     int
	loadText string
}

func m052aaProcessPathWithinCheckout(processCWD, checkoutRoot string) bool {
	if processCWD == "" || checkoutRoot == "" {
		return false
	}
	canonicalPath := func(path string) (string, error) {
		absolute, err := filepath.Abs(path)
		if err != nil {
			return "", err
		}
		resolved, err := filepath.EvalSymlinks(absolute)
		if err == nil {
			return filepath.Clean(resolved), nil
		}
		return filepath.Clean(absolute), nil
	}
	processPath, err := canonicalPath(processCWD)
	if err != nil {
		return false
	}
	rootPath, err := canonicalPath(checkoutRoot)
	if err != nil {
		return false
	}
	relative, err := filepath.Rel(rootPath, processPath)
	return err == nil && relative != ".." && !strings.HasPrefix(relative, ".."+string(filepath.Separator))
}

func m052aaIsGoTestCommand(args []string) bool {
	if len(args) == 0 {
		return false
	}
	if filepath.Base(args[0]) == "go" && len(args) > 1 && args[1] == "test" {
		return true
	}
	if strings.HasSuffix(filepath.Base(args[0]), ".test") {
		return true
	}
	for _, argument := range args {
		lower := strings.ToLower(argument)
		if strings.Contains(lower, "optimization_go_test_runner.py") || strings.Contains(lower, "m052aa_join_frame_aa.py") {
			return true
		}
	}
	return false
}

func m052aaIsConcurrentGoTestProcess(pid int, args []string, processCWD, checkoutRoot string, ancestors map[int]struct{}) bool {
	if pid <= 0 {
		return false
	}
	if _, isCurrentRunner := ancestors[pid]; isCurrentRunner {
		return false
	}
	return m052aaIsGoTestCommand(args) && m052aaProcessPathWithinCheckout(processCWD, checkoutRoot)
}

func m052aaReadProcessParentPID(pid int) (int, error) {
	contents, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "stat"))
	if err != nil {
		return 0, err
	}
	closingCommand := strings.LastIndexByte(string(contents), ')')
	if closingCommand < 0 {
		return 0, fmt.Errorf("process %d stat has no command terminator", pid)
	}
	fields := strings.Fields(string(contents[closingCommand+1:]))
	if len(fields) < 2 {
		return 0, fmt.Errorf("process %d stat has no parent pid", pid)
	}
	parentPID, err := strconv.Atoi(fields[1])
	if err != nil || parentPID < 0 {
		return 0, fmt.Errorf("process %d has invalid parent pid %q", pid, fields[1])
	}
	return parentPID, nil
}

func m052aaCurrentProcessAncestors() (map[int]struct{}, error) {
	ancestors := make(map[int]struct{})
	for pid := os.Getpid(); pid > 0; {
		if _, seen := ancestors[pid]; seen {
			break
		}
		ancestors[pid] = struct{}{}
		parentPID, err := m052aaReadProcessParentPID(pid)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				break
			}
			return nil, fmt.Errorf("read parent of process %d: %w", pid, err)
		}
		if parentPID == 0 || parentPID == pid {
			break
		}
		pid = parentPID
	}
	return ancestors, nil
}

func m052aaFindCheckoutRoot() (string, error) {
	current, err := os.Getwd()
	if err != nil {
		return "", fmt.Errorf("get test working directory: %w", err)
	}
	for {
		info, statErr := os.Stat(filepath.Join(current, "go.mod"))
		if statErr == nil && !info.IsDir() {
			resolved, resolveErr := filepath.EvalSymlinks(current)
			if resolveErr == nil {
				return resolved, nil
			}
			return current, nil
		}
		parent := filepath.Dir(current)
		if parent == current {
			return "", fmt.Errorf("no checkout go.mod found from %q", current)
		}
		current = parent
	}
}

func m052aaFindConcurrentGoTestProcesses(checkoutRoot string) ([]int, error) {
	ancestors, err := m052aaCurrentProcessAncestors()
	if err != nil {
		return nil, err
	}
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return nil, fmt.Errorf("read process table: %w", err)
	}
	concurrent := make([]int, 0)
	for _, entry := range entries {
		pid, parseErr := strconv.Atoi(entry.Name())
		if parseErr != nil || pid <= 0 {
			continue
		}
		if _, currentTree := ancestors[pid]; currentTree {
			continue
		}
		processPath := filepath.Join("/proc", entry.Name())
		commandLine, readErr := os.ReadFile(filepath.Join(processPath, "cmdline"))
		if readErr != nil {
			if errors.Is(readErr, os.ErrNotExist) {
				continue
			}
			return nil, fmt.Errorf("read command line for process %d: %w", pid, readErr)
		}
		if len(commandLine) == 0 {
			continue
		}
		args := strings.Split(strings.TrimRight(string(commandLine), "\x00"), "\x00")
		if !m052aaIsGoTestCommand(args) {
			continue
		}
		cwd, readErr := os.Readlink(filepath.Join(processPath, "cwd"))
		if readErr != nil {
			if errors.Is(readErr, os.ErrNotExist) {
				continue
			}
			return nil, fmt.Errorf("read working directory for process %d: %w", pid, readErr)
		}
		if m052aaIsConcurrentGoTestProcess(pid, args, cwd, checkoutRoot, ancestors) {
			concurrent = append(concurrent, pid)
		}
	}
	sort.Ints(concurrent)
	return concurrent, nil
}

func m052aaJoinFrameScheduleConfig() m052aaJoinFrameSchedule {
	return m052aaJoinFrameSchedule{
		pairSamples: 16,
		passes:      256,
		leftCount:   4096,
		rightCount:  256,
		keyCount:    128,
	}
}

func m052aaJoinFrameBenchmarkPairs() []m052aaJoinFramePair {
	schedule := m052aaJoinFrameScheduleConfig()
	leftRows := make([]sqlExecRow, schedule.leftCount)
	rightRows := make([]sqlExecRow, schedule.rightCount)
	for index := range leftRows {
		leftRows[index] = newSQLSingleSourceExecRowAt("l", SQLRow{
			"id": int64(index),
			"k":  int64(index % schedule.keyCount),
		}, index)
	}
	for index := range rightRows {
		rightRows[index] = newSQLSingleSourceExecRowAt("r", SQLRow{
			"k":     int64(index % schedule.keyCount),
			"value": int64(index),
		}, index)
	}

	pairs := make([]m052aaJoinFramePair, 0, 8192)
	for _, left := range leftRows {
		key := sqlField(left, "l", "k").(int64)
		for _, right := range rightRows {
			if sqlField(right, "r", "k").(int64) == key {
				pairs = append(pairs, m052aaJoinFramePair{left: left, right: right})
			}
		}
	}
	return pairs
}

func m052aaInspectPinnedHostGate(loadavgText string, logicalCPUs int) (m052aaPinnedHostSample, []string, error) {
	fields := strings.Fields(loadavgText)
	if len(fields) < 4 {
		return m052aaPinnedHostSample{}, nil, fmt.Errorf("loadavg needs at least four fields")
	}
	load1, err := strconv.ParseFloat(fields[0], 64)
	if err != nil {
		return m052aaPinnedHostSample{}, nil, fmt.Errorf("parse load1: %w", err)
	}
	if math.IsNaN(load1) || math.IsInf(load1, 0) || load1 < 0 {
		return m052aaPinnedHostSample{}, nil, fmt.Errorf("load1 must be finite and non-negative")
	}
	load5, err := strconv.ParseFloat(fields[1], 64)
	if err != nil {
		return m052aaPinnedHostSample{}, nil, fmt.Errorf("parse load5: %w", err)
	}
	if math.IsNaN(load5) || math.IsInf(load5, 0) || load5 < 0 {
		return m052aaPinnedHostSample{}, nil, fmt.Errorf("load5 must be finite and non-negative")
	}
	load15, err := strconv.ParseFloat(fields[2], 64)
	if err != nil {
		return m052aaPinnedHostSample{}, nil, fmt.Errorf("parse load15: %w", err)
	}
	if math.IsNaN(load15) || math.IsInf(load15, 0) || load15 < 0 {
		return m052aaPinnedHostSample{}, nil, fmt.Errorf("load15 must be finite and non-negative")
	}
	runnableField := strings.Split(fields[3], "/")
	if len(runnableField) != 2 {
		return m052aaPinnedHostSample{}, nil, fmt.Errorf("parse runnable tasks %q", fields[3])
	}
	runnable, err := strconv.Atoi(runnableField[0])
	if err != nil || runnable < 0 {
		return m052aaPinnedHostSample{}, nil, fmt.Errorf("parse runnable tasks %q", fields[3])
	}
	total, err := strconv.Atoi(runnableField[1])
	if err != nil || total < runnable {
		return m052aaPinnedHostSample{}, nil, fmt.Errorf("parse total tasks %q", fields[3])
	}

	sample := m052aaPinnedHostSample{
		load1:    load1,
		load5:    load5,
		load15:   load15,
		runnable: runnable,
		cpus:     logicalCPUs,
		loadText: strings.Join(fields[:3], "/"),
	}
	failures := make([]string, 0, 5)
	if load1 >= 8 {
		failures = append(failures, "load1")
	}
	if load5 >= 8 {
		failures = append(failures, "load5")
	}
	if load15 >= 8 {
		failures = append(failures, "load15")
	}
	if runnable > 8 {
		failures = append(failures, "runnable")
	}
	if logicalCPUs != 32 {
		failures = append(failures, "cpus")
	}
	return sample, failures, nil
}

func m052aaHasGateFailure(failures []string, name string) bool {
	for _, failure := range failures {
		if failure == name {
			return true
		}
	}
	return false
}

func m052aaPinnedResourceCounterWithinTolerance(first, second uint64) bool {
	if first == second {
		return true
	}
	larger := first
	if second > larger {
		larger = second
	}
	if larger == 0 {
		return false
	}
	var difference uint64
	if first > second {
		difference = first - second
	} else {
		difference = second - first
	}
	return float64(difference)/float64(larger) <= 0.0001
}

type m052aaJoinFrameWindow struct {
	duration time.Duration
	bytes    uint64
	allocs   uint64
}

type m052aaJoinFrameAASample struct {
	order string
	armA  m052aaJoinFrameWindow
	armB  m052aaJoinFrameWindow
}

type m052aaJoinFrameCandidateSample struct {
	order     string
	current   m052aaJoinFrameWindow
	candidate m052aaJoinFrameWindow
}

var m052aaJoinFrameCalibrationSink sqlExecRow

func TestM052AAJoinFramePinnedCalibration(t *testing.T) {
	if os.Getenv("HATRIE_M052AA_JOIN_FRAME_AA") != "1" {
		t.Skip("one-shot controller must authorize the pinned calibration")
	}
	if runtime.GOMAXPROCS(0) != 1 || runtime.NumCPU() != 1 {
		fmt.Printf("m052aa_host_gate=defer reason=process_not_single_cpu gomaxprocs=%d process_cpus=%d measurement_not_started\n", runtime.GOMAXPROCS(0), runtime.NumCPU())
		t.Skip("pinned Go process must use one CPU and GOMAXPROCS=1")
	}
	hostCPUs, err := strconv.Atoi(os.Getenv("HATRIE_OPTIMIZATION_HOST_CPU_LIMIT"))
	if err != nil {
		fmt.Printf("m052aa_host_gate=defer reason=host_cpu_count_unavailable measurement_not_started\n")
		t.Skip("isolated runner did not provide the pre-pin host CPU count")
	}
	loadavg, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		t.Fatalf("read in-test host gate: %v", err)
	}
	sample, failures, err := m052aaInspectPinnedHostGate(string(loadavg), hostCPUs)
	if err != nil {
		t.Fatalf("parse in-test host gate: %v", err)
	}
	if len(failures) != 0 {
		fmt.Printf("m052aa_host_gate=defer stage=in-test load=%s runnable=%d cpus=%d failed=%s measurement_not_started\n", sample.loadText, sample.runnable, sample.cpus, strings.Join(failures, ","))
		t.Skip("fresh in-test strict 8/8 host gate failed")
	}
	checkoutRoot, err := m052aaFindCheckoutRoot()
	if err != nil {
		t.Fatalf("locate checkout for in-test concurrency gate: %v", err)
	}
	concurrentPIDs, err := m052aaFindConcurrentGoTestProcesses(checkoutRoot)
	if err != nil {
		t.Fatalf("scan same-checkout Go test processes before timing: %v", err)
	}
	if len(concurrentPIDs) != 0 {
		fmt.Printf("m052aa_host_gate=defer stage=in-test reason=concurrent_same_checkout_go_test pids=%v measurement_not_started\n", concurrentPIDs)
		t.Skip("another same-checkout Go test process is active")
	}
	fmt.Printf("m052aa_host_gate=pass stage=in-test load=%s runnable=%d cpus=%d process_cpus=%d gomaxprocs=%d\n", sample.loadText, sample.runnable, sample.cpus, runtime.NumCPU(), runtime.GOMAXPROCS(0))

	schedule := m052aaJoinFrameScheduleConfig()
	pairs := m052aaJoinFrameBenchmarkPairs()
	if len(pairs) != 8192 {
		t.Fatalf("calibration pair fixture has %d envelopes, want 8192", len(pairs))
	}
	var frame sqlExecRow
	for index, pair := range pairs {
		want := mergeSQLRows(pair.left, pair.right)
		m052aaReuseSQLExecRow(&frame, pair.left, pair.right)
		if !reflect.DeepEqual(frame, want) {
			t.Fatalf("candidate frame differs from mergeSQLRows at pair %d: got=%#v want=%#v", index, frame, want)
		}
	}

	fmt.Printf("m052aa_schedule_started=true pairs=%d passes=%d left=%d right=%d keys=%d envelopes=%d\n", schedule.pairSamples, schedule.passes, schedule.leftCount, schedule.rightCount, schedule.keyCount, len(pairs))
	aaSamples := m052aaRunPinnedAA(t, pairs, schedule)
	if err := m052aaCheckPinnedAA(t, aaSamples); err != nil {
		t.Fatal(err)
	}
	candidateSamples := m052aaRunPinnedCandidate(t, pairs, schedule)
	if err := m052aaCheckPinnedCandidate(t, candidateSamples); err != nil {
		t.Fatal(err)
	}
	fmt.Printf("m052aa_schedule_complete=true aa_pairs=%d candidate_pairs=%d\n", len(aaSamples), len(candidateSamples))
}

func m052aaRunPinnedAA(t *testing.T, pairs []m052aaJoinFramePair, schedule m052aaJoinFrameSchedule) []m052aaJoinFrameAASample {
	t.Helper()
	samples := make([]m052aaJoinFrameAASample, 0, schedule.pairSamples)
	for index := 0; index < schedule.pairSamples; index++ {
		sample := m052aaJoinFrameAASample{}
		if index%2 == 0 {
			sample.order = "AB"
			sample.armA = m052aaMeasureJoinFrameWindow(pairs, schedule.passes, false)
			sample.armB = m052aaMeasureJoinFrameWindow(pairs, schedule.passes, false)
		} else {
			sample.order = "BA"
			sample.armB = m052aaMeasureJoinFrameWindow(pairs, schedule.passes, false)
			sample.armA = m052aaMeasureJoinFrameWindow(pairs, schedule.passes, false)
		}
		samples = append(samples, sample)
		t.Logf("m052aa_aa_pair=%02d order=%s arm_a_ns=%d arm_a_bytes=%d arm_a_allocs=%d arm_b_ns=%d arm_b_bytes=%d arm_b_allocs=%d ratio_a_over_b=%.6f", index+1, sample.order, sample.armA.duration.Nanoseconds(), sample.armA.bytes, sample.armA.allocs, sample.armB.duration.Nanoseconds(), sample.armB.bytes, sample.armB.allocs, float64(sample.armA.duration)/float64(sample.armB.duration))
	}
	return samples
}

func m052aaCheckPinnedAA(t *testing.T, samples []m052aaJoinFrameAASample) error {
	t.Helper()
	aTimes := make([]float64, 0, len(samples))
	bTimes := make([]float64, 0, len(samples))
	ratios := make([]float64, 0, len(samples))
	for index, sample := range samples {
		aTimes = append(aTimes, float64(sample.armA.duration))
		bTimes = append(bTimes, float64(sample.armB.duration))
		ratios = append(ratios, float64(sample.armA.duration)/float64(sample.armB.duration))
		if !m052aaPinnedResourceCounterWithinTolerance(sample.armA.bytes, sample.armB.bytes) {
			return fmt.Errorf("A/A byte counter mismatch at pair %d: %d vs %d (limit 0.01%%)", index+1, sample.armA.bytes, sample.armB.bytes)
		}
		if !m052aaPinnedResourceCounterWithinTolerance(sample.armA.allocs, sample.armB.allocs) {
			return fmt.Errorf("A/A allocation counter mismatch at pair %d: %d vs %d (limit 0.01%%)", index+1, sample.armA.allocs, sample.armB.allocs)
		}
	}
	aSpread := m052aaRelativeSpread(aTimes)
	bSpread := m052aaRelativeSpread(bTimes)
	ratioSpread := m052aaRelativeSpread(ratios)
	t.Logf("m052aa_aa_summary arm_a_spread=%.6f arm_b_spread=%.6f paired_ratio_spread=%.6f limit=0.05 resource_tolerance=0.0001", aSpread, bSpread, ratioSpread)
	if aSpread > 0.05 || bSpread > 0.05 || ratioSpread > 0.05 {
		return fmt.Errorf("unchanged-source A/A stability failed: arm A %.2f%%, arm B %.2f%%, paired ratio %.2f%%; limit 5%%", aSpread*100, bSpread*100, ratioSpread*100)
	}
	return nil
}

func m052aaRunPinnedCandidate(t *testing.T, pairs []m052aaJoinFramePair, schedule m052aaJoinFrameSchedule) []m052aaJoinFrameCandidateSample {
	t.Helper()
	samples := make([]m052aaJoinFrameCandidateSample, 0, schedule.pairSamples)
	for index := 0; index < schedule.pairSamples; index++ {
		sample := m052aaJoinFrameCandidateSample{}
		if index%2 == 0 {
			sample.order = "AB"
			sample.current = m052aaMeasureJoinFrameWindow(pairs, schedule.passes, false)
			sample.candidate = m052aaMeasureJoinFrameWindow(pairs, schedule.passes, true)
		} else {
			sample.order = "BA"
			sample.candidate = m052aaMeasureJoinFrameWindow(pairs, schedule.passes, true)
			sample.current = m052aaMeasureJoinFrameWindow(pairs, schedule.passes, false)
		}
		samples = append(samples, sample)
		t.Logf("m052aa_candidate_pair=%02d order=%s current_ns=%d current_bytes=%d current_allocs=%d reusable_ns=%d reusable_bytes=%d reusable_allocs=%d ratio_reusable_over_current=%.6f", index+1, sample.order, sample.current.duration.Nanoseconds(), sample.current.bytes, sample.current.allocs, sample.candidate.duration.Nanoseconds(), sample.candidate.bytes, sample.candidate.allocs, float64(sample.candidate.duration)/float64(sample.current.duration))
	}
	return samples
}

func m052aaCheckPinnedCandidate(t *testing.T, samples []m052aaJoinFrameCandidateSample) error {
	t.Helper()
	currentTimes := make([]float64, 0, len(samples))
	candidateTimes := make([]float64, 0, len(samples))
	ratios := make([]float64, 0, len(samples))
	currentBytes := make([]float64, 0, len(samples))
	candidateBytes := make([]float64, 0, len(samples))
	currentAllocs := make([]float64, 0, len(samples))
	candidateAllocs := make([]float64, 0, len(samples))
	for _, sample := range samples {
		currentTimes = append(currentTimes, float64(sample.current.duration))
		candidateTimes = append(candidateTimes, float64(sample.candidate.duration))
		ratios = append(ratios, float64(sample.candidate.duration)/float64(sample.current.duration))
		currentBytes = append(currentBytes, float64(sample.current.bytes))
		candidateBytes = append(candidateBytes, float64(sample.candidate.bytes))
		currentAllocs = append(currentAllocs, float64(sample.current.allocs))
		candidateAllocs = append(candidateAllocs, float64(sample.candidate.allocs))
	}
	currentMedianTime := m052aaMedian(currentTimes)
	candidateMedianTime := m052aaMedian(candidateTimes)
	ratioSpread := m052aaRelativeSpread(ratios)
	currentMedianBytes := m052aaMedian(currentBytes)
	candidateMedianBytes := m052aaMedian(candidateBytes)
	currentMedianAllocs := m052aaMedian(currentAllocs)
	candidateMedianAllocs := m052aaMedian(candidateAllocs)
	t.Logf("m052aa_candidate_summary median_current_ns=%.0f median_reusable_ns=%.0f reusable_over_current=%.6f paired_ratio_spread=%.6f median_current_bytes=%.0f median_reusable_bytes=%.0f median_current_allocs=%.0f median_reusable_allocs=%.0f", currentMedianTime, candidateMedianTime, candidateMedianTime/currentMedianTime, ratioSpread, currentMedianBytes, candidateMedianBytes, currentMedianAllocs, candidateMedianAllocs)
	if ratioSpread > 0.05 {
		return fmt.Errorf("candidate paired-ratio spread %.2f%% exceeds 5%%", ratioSpread*100)
	}
	if candidateMedianTime/currentMedianTime > 0.90 {
		return fmt.Errorf("candidate median frame time gain is below 10%%: reusable/current %.4f", candidateMedianTime/currentMedianTime)
	}
	if !m052aaCounterGainExceedsTolerance(uint64(currentMedianBytes), uint64(candidateMedianBytes)) {
		return fmt.Errorf("candidate median bytes did not improve by more than 0.01%%")
	}
	if !m052aaCounterGainExceedsTolerance(uint64(currentMedianAllocs), uint64(candidateMedianAllocs)) {
		return fmt.Errorf("candidate median allocations did not improve by more than 0.01%%")
	}
	return nil
}

func m052aaMeasureJoinFrameWindow(pairs []m052aaJoinFramePair, passes int, reuse bool) m052aaJoinFrameWindow {
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	started := time.Now()
	var output sqlExecRow
	for pass := 0; pass < passes; pass++ {
		for _, pair := range pairs {
			if reuse {
				m052aaReuseSQLExecRow(&output, pair.left, pair.right)
			} else {
				output = mergeSQLRows(pair.left, pair.right)
			}
		}
	}
	duration := time.Since(started)
	runtime.ReadMemStats(&after)
	m052aaJoinFrameCalibrationSink = output
	return m052aaJoinFrameWindow{
		duration: duration,
		bytes:    after.TotalAlloc - before.TotalAlloc,
		allocs:   after.Mallocs - before.Mallocs,
	}
}

func m052aaRelativeSpread(values []float64) float64 {
	if len(values) == 0 {
		return math.Inf(1)
	}
	minimum, maximum := values[0], values[0]
	for _, value := range values[1:] {
		if value < minimum {
			minimum = value
		}
		if value > maximum {
			maximum = value
		}
	}
	if minimum <= 0 || math.IsNaN(minimum) || math.IsNaN(maximum) || math.IsInf(maximum, 0) {
		return math.Inf(1)
	}
	return maximum/minimum - 1
}

func m052aaMedian(values []float64) float64 {
	if len(values) == 0 {
		return math.NaN()
	}
	ordered := append([]float64(nil), values...)
	sort.Float64s(ordered)
	middle := len(ordered) / 2
	if len(ordered)%2 == 1 {
		return ordered[middle]
	}
	return (ordered[middle-1] + ordered[middle]) / 2
}

func m052aaCounterGainExceedsTolerance(current, candidate uint64) bool {
	if current == 0 || candidate >= current {
		return false
	}
	return float64(current-candidate)/float64(current) > 0.0001
}
