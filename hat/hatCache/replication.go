package hatCache

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"hatrie_cache/hat/hatAuth"
	"hatrie_cache/hat/hatCommand"
	"hatrie_cache/hat/hatReplication"
	"hatrie_cache/hat/hatTrace"
	"hatrie_cache/internal/jsonwire"

	"google.golang.org/grpc"
)

const DefaultReplicationTimeout = 2 * time.Second
const DefaultReplicationRetryInterval = 250 * time.Millisecond
const DefaultReplicationDeadLetterLimit = 128
const DefaultReplicationCircuitBreakerFailures = 5
const DefaultReplicationCircuitBreakerCooldown = 30 * time.Second
const DefaultReplicationBatchMaxBytes = 1 << 20
const DefaultReplicationMaxInFlightTargets = 4
const DefaultReplicationGRPCStreamWindow = 32
const MaxReplicationGRPCStreamWindow = 1024
const DefaultReplicationGRPCLiveBatchMaxCommands = 32
const MaxReplicationGRPCLiveBatchMaxCommands = 1024
const DefaultReplicationGRPCLiveBatchWindow = time.Duration(0)
const defaultReplicationGRPCLiveBatchYields = 16
const maxHTTPReplicationResponseBytes = 1 << 20
const maxHTTPResponseDrainBytes = 1 << 20
const minCompressedReplicationRequestBytes = 16 << 10
const defaultReplicationSyncKeyPageSize = 1024
const replicationLinearGroupTaskLimit = 16
const replicationLinearGroupTargetLimit = 4
const replicationGenericTargetSortLimit = 16
const replicationOwnerBackingGroupSize = 4
const replicationBatchEnvelopeCommand = "INTERNALBATCHV2"
const replicationSetBinaryCommand = "INTERNALSETV2"
const replicationSetCompactCommand = "INTERNALSETV3"
const replicationDigestCommand = "INTERNALDIGESTV1"
const replicationMetaFencingToken = "_hatrie_replication_fencing_token"

type ReplicationTransport = hatReplication.Transport

const (
	ReplicationTransportHTTP       = hatReplication.TransportHTTP
	ReplicationTransportGRPCStream = hatReplication.TransportGRPCStream
)

func ParseReplicationTransport(value string) (ReplicationTransport, error) {
	return hatReplication.ParseTransport(value)
}

var (
	errReplicationResponseTooLarge = hatCommand.ErrResponseTooLarge
	ErrAsyncReplicationDisabled    = errors.New("hatriecache: asynchronous replication is not configured")
	ErrAsyncReplicationClosed      = errors.New("hatriecache: asynchronous replication is closed")
)

type HTTPReplicatorOptions struct {
	Context                 context.Context
	Self                    string
	Topology                *TopologyStore
	ReplicationSchema       ReplicationSchemaContract
	ReplicationRegionPolicy ReplicationRegionPolicy
	ReplicationKeyPrefixes  []string
	Election                *ElectionStore
	Client                  *http.Client
	Timeout                 time.Duration
	AsyncQueueSize          int
	// AsyncQueueMaxBytes bounds estimated resident bytes in queued and in-flight
	// asynchronous replication jobs. Zero disables the byte budget.
	AsyncQueueMaxBytes       int64
	AsyncRetryInterval       time.Duration
	AsyncMaxAttempts         uint
	AsyncDeadLetterLimit     int
	AsyncOutbox              *ReplicationOutboxStore
	Journal                  *CommandJournal
	CircuitBreakerFailures   int
	CircuitBreakerCooldown   time.Duration
	WireFormat               CommandWireFormat
	AuthToken                string
	ReplicationBatchMaxBytes int
	MaxInFlightTargets       int
	Transport                ReplicationTransport
	GRPCStreamWindow         int
	GRPCLiveBatchMaxCommands int
	GRPCLiveBatchWindow      time.Duration
	DisableHTTPFallback      bool
	GRPCDialOptions          []grpc.DialOption
	// ProtocolVersions optionally advertises the HTTP command compatibility
	// range to replication peers. Zero preserves legacy header omission.
	ProtocolVersions hatCommand.ProtocolVersionRange
}

type HTTPReplicator struct {
	mu                       sync.RWMutex
	self                     string
	topology                 *TopologyStore
	replicationSchema        ReplicationSchemaContract
	regionPolicy             ReplicationRegionPolicy
	keyPrefixes              []string
	election                 *ElectionStore
	client                   *http.Client
	timeout                  time.Duration
	queue                    chan replicationJob
	retry                    time.Duration
	attempts                 uint
	wireFormat               CommandWireFormat
	authToken                string
	outbox                   *ReplicationOutboxStore
	journal                  *CommandJournal
	breakerFailures          int
	breakerCooldown          time.Duration
	batchMaxBytes            int
	maxQueueBytes            uint64
	maxInFlight              int
	transport                ReplicationTransport
	grpcStreamWindow         int
	grpcLiveBatchMaxCommands int
	grpcLiveBatchWindow      time.Duration
	disableHTTPFallback      bool
	grpcDialOptions          []grpc.DialOption
	grpcLiveSession          *replicationGRPCSyncSession
	protocolVersions         hatCommand.ProtocolVersionRange
	grpcLiveCancel           context.CancelFunc
	grpcStreamBatches        atomic.Uint64
	breakers                 map[string]replicationCircuitBreakerState
	digestUnsupported        map[string]replicationDigestCapability
	capabilityNow            func() time.Time
	done                     chan struct{}
	stopped                  chan struct{}
	resume                   chan struct{}
	asyncCtx                 context.Context
	cancel                   context.CancelFunc
	close                    sync.Once
	closed                   bool
	paused                   bool
	sequence                 uint64
	queueSeq                 uint64
	deadSeq                  uint64
	deadLimit                int
	pending                  []replicationQueueMeta // len counts live jobs from pendingHead, wrapping at cap
	pendingHead              int
	pendingIDUpper           uint64
	outboxRestoreCursor      uint64
	outboxRestoreBacklog     bool
	deadLetters              []ReplicationDeadLetter
	queueStats               ReplicationQueueStats
	last                     ReplicationResult
	metrics                  replicationMetrics
}

type ReplicationResult = hatReplication.Result
type ReplicationDeadLetter = hatReplication.DeadLetter
type ReplicationCircuitBreakerTarget = hatReplication.CircuitBreakerTarget
type ReplicationQueueStats = hatReplication.QueueStats
type ReplicationTargetResult = hatReplication.TargetResult
type ReplicationMetricsSnapshot = hatReplication.MetricsSnapshot
type ReplicationHistogramSnapshot = hatReplication.HistogramSnapshot
type replicationMetrics = hatReplication.Metrics

func (replicator *HTTPReplicator) recordReplicationTargetLatency(target TopologyNode, duration time.Duration) {
	if replicator != nil {
		replicator.metrics.ObserveTargetLatency(replicationMetricsTarget(target), duration)
	}
}

func (replicator *HTTPReplicator) recordReplicationBatchSize(target TopologyNode, items int) {
	if replicator != nil {
		replicator.metrics.ObserveTargetBatchItems(replicationMetricsTarget(target), items)
	}
}

func (replicator *HTTPReplicator) recordReplicationWireBytes(target TopologyNode, bytes uint64, contentEncoding string) {
	if replicator != nil {
		replicator.metrics.ObserveTargetWireBytes(replicationMetricsTarget(target), contentEncoding, bytes)
	}
}

func (replicator *HTTPReplicator) recordReplicationRetryDelay(duration time.Duration) {
	if replicator != nil {
		replicator.metrics.ObserveRetryDelay(duration)
	}
}

func (replicator *HTTPReplicator) recordReplicationCircuitTransition(target TopologyNode, state string) {
	if replicator != nil && strings.TrimSpace(state) != "" {
		replicator.metrics.RecordCircuitTransition(replicationMetricsTarget(target), state)
	}
}

// MetricsSnapshot returns an independent point-in-time transport metrics copy.
func (replicator *HTTPReplicator) MetricsSnapshot() ReplicationMetricsSnapshot {
	if replicator == nil {
		return ReplicationMetricsSnapshot{}
	}
	return replicator.metrics.Snapshot()
}

func (replicator *HTTPReplicator) recordReplicationQueueWait(duration time.Duration) {
	if replicator != nil {
		replicator.metrics.ObserveQueueWait(duration)
	}
}

func (replicator *HTTPReplicator) recordReplicationQueueService(duration time.Duration) {
	if replicator != nil {
		replicator.metrics.ObserveQueueService(duration)
	}
}

func replicationMetricsTarget(target TopologyNode) string {
	if value := strings.TrimSpace(target.ID); value != "" {
		return value
	}
	if value := strings.TrimSpace(target.Address); value != "" {
		return value
	}
	return "unknown"
}

func sortedReplicationMetricTargets[T any](values map[string]T) []string {
	targets := make([]string, 0, len(values))
	for target := range values {
		targets = append(targets, target)
	}
	sort.Strings(targets)
	return targets
}

type replicationPayloadKind int

const (
	replicationPayloadNone replicationPayloadKind = iota
	replicationPayloadSet
	replicationPayloadDelete
)

const (
	replicationMetaSourceNode          = "_hatrie_replication_source"
	replicationMetaSequence            = "_hatrie_replication_sequence"
	replicationMetaTopologyFingerprint = "_hatrie_topology_fingerprint"
)

type replicationTask struct {
	target       TopologyNode
	payload      CacheCommandRequest
	payloadBytes int
}

type liveReplicationTargetSelection struct {
	single      TopologyNode
	multiple    []TopologyNode
	fingerprint string
}

func (selection *liveReplicationTargetSelection) append(target TopologyNode, capacity int) {
	if selection.single.ID == "" {
		selection.single = target
		return
	}
	if selection.multiple == nil {
		selection.multiple = make([]TopologyNode, 0, capacity)
		selection.multiple = append(selection.multiple, selection.single)
	}
	selection.multiple = append(selection.multiple, target)
}

func (selection *liveReplicationTargetSelection) sortMultiple() {
	if len(selection.multiple) > 1 {
		slices.SortFunc(selection.multiple, func(a, b TopologyNode) int {
			return strings.Compare(a.ID, b.ID)
		})
	}
}

type plannedReplicationBatch struct {
	last    ReplicationResult
	tasks   []replicationTask
	entries int
	seen    bool
}

type replicationTaskGroup struct {
	target                 TopologyNode
	payloads               []CacheCommandRequest
	syncPayloads           []replicationSyncPayload
	syncPayloadArena       *replicationSyncPayloadArena
	syncPayloadIndexes     []uint32
	syncPayloadRecordStart uint32
	syncPayloadRecordCount uint32
	keys                   []string
	payloadBytes           []int
	deferredMetadata       bool
	metadataSource         string
	metadataTopology       string
	metadataFencingToken   uint64
}

func (group replicationTaskGroup) replicationSyncPayloadBatch() replicationSyncPayloadBatch {
	return replicationSyncPayloadBatch{
		inline:  group.syncPayloads,
		arena:   group.syncPayloadArena,
		indexes: group.syncPayloadIndexes,
		start:   group.syncPayloadRecordStart,
		count:   group.syncPayloadRecordCount,
	}
}

type replicationRoutingSnapshot struct {
	topology    ClusterTopology
	shards      []TopologyShard
	inactive    map[string]bool
	leaders     []ElectionLeader
	targets     [][]TopologyNode
	self        string
	fingerprint string
}

type replicationJob struct {
	id         uint64
	journalSeq uint64
	result     ReplicationResult
	tasks      []replicationTask
	enqueuedAt time.Time
}

type replicationQueueMeta struct {
	id             uint64
	key            string
	targets        []string
	enqueuedAt     time.Time
	estimatedBytes uint64
}

type replicationCircuitBreakerState struct {
	state             string
	failures          int
	openedAt          *time.Time
	openUntil         *time.Time
	lastFailureAt     *time.Time
	lastSuccessAt     *time.Time
	lastFailureReason string
}

const (
	replicationCircuitClosed   = string(hatReplication.StateClosed)
	replicationCircuitOpen     = string(hatReplication.StateOpen)
	replicationCircuitHalfOpen = string(hatReplication.StateHalfOpen)
)

type ReplicationSafetyStore struct {
	mu   sync.Mutex
	last map[string]uint64
}

type replicationSafetyToken struct {
	scope    string
	sequence uint64
}

func NewReplicationSafetyStore() *ReplicationSafetyStore {
	return &ReplicationSafetyStore{last: map[string]uint64{}}
}

func (store *ReplicationSafetyStore) Check(source string, sequence uint64) (replicationSafetyToken, bool) {
	return store.checkScope("source:"+source, sequence)
}

func (store *ReplicationSafetyStore) CheckKey(source string, key string, sequence uint64) (replicationSafetyToken, bool) {
	if source == "" || sequence == 0 {
		return replicationSafetyToken{}, false
	}
	if strings.TrimSpace(key) == "" {
		return store.Check(source, sequence)
	}
	scope := "key:" + strconv.Itoa(len(source)) + ":" + source + key
	return store.checkScope(scope, sequence)
}

func (store *ReplicationSafetyStore) checkScope(scope string, sequence uint64) (replicationSafetyToken, bool) {
	if store == nil || scope == "source:" || sequence == 0 {
		return replicationSafetyToken{}, false
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	token := replicationSafetyToken{scope: scope, sequence: sequence}
	return token, sequence <= store.last[scope]
}

func (store *ReplicationSafetyStore) Commit(token replicationSafetyToken) {
	if store == nil || token.scope == "" || token.sequence == 0 {
		return
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if token.sequence > store.last[token.scope] {
		store.last[token.scope] = token.sequence
	}
}

func NewHTTPReplicator(options HTTPReplicatorOptions) *HTTPReplicator {
	client := options.Client
	if client == nil {
		client = http.DefaultClient
	}
	timeout := options.Timeout
	if timeout == 0 {
		timeout = DefaultReplicationTimeout
	}
	wireFormat := options.WireFormat
	if wireFormat == "" {
		wireFormat = DefaultCommandWireFormat
	} else if parsed, err := ParseCommandWireFormat(string(wireFormat)); err == nil {
		wireFormat = parsed
	} else {
		wireFormat = DefaultCommandWireFormat
	}
	transport, err := ParseReplicationTransport(string(options.Transport))
	if err != nil {
		transport = ReplicationTransportHTTP
	}
	replicator := &HTTPReplicator{
		self:                     strings.TrimSpace(options.Self),
		topology:                 options.Topology,
		replicationSchema:        options.ReplicationSchema,
		regionPolicy:             options.ReplicationRegionPolicy,
		keyPrefixes:              normalizeReplicationKeyPrefixes(options.ReplicationKeyPrefixes),
		election:                 options.Election,
		client:                   client,
		timeout:                  timeout,
		wireFormat:               wireFormat,
		authToken:                hatAuth.Normalize(options.AuthToken),
		outbox:                   options.AsyncOutbox,
		journal:                  options.Journal,
		breakerFailures:          options.CircuitBreakerFailures,
		breakerCooldown:          options.CircuitBreakerCooldown,
		batchMaxBytes:            options.ReplicationBatchMaxBytes,
		maxInFlight:              options.MaxInFlightTargets,
		transport:                transport,
		grpcStreamWindow:         options.GRPCStreamWindow,
		grpcLiveBatchMaxCommands: options.GRPCLiveBatchMaxCommands,
		grpcLiveBatchWindow:      options.GRPCLiveBatchWindow,
		protocolVersions:         options.ProtocolVersions,
		disableHTTPFallback:      options.DisableHTTPFallback,
		grpcDialOptions:          append([]grpc.DialOption(nil), options.GRPCDialOptions...),
	}
	if replicator.outbox != nil && replicator.journal != nil {
		_ = replicator.outbox.AttachJournal(replicator.journal)
	}
	if replicator.batchMaxBytes == 0 {
		replicator.batchMaxBytes = DefaultReplicationBatchMaxBytes
	} else if replicator.batchMaxBytes < 0 {
		replicator.batchMaxBytes = 0
	}
	if options.AsyncQueueMaxBytes > 0 {
		replicator.maxQueueBytes = uint64(options.AsyncQueueMaxBytes)
	}
	if replicator.maxInFlight == 0 {
		replicator.maxInFlight = DefaultReplicationMaxInFlightTargets
	} else if replicator.maxInFlight < 0 {
		replicator.maxInFlight = 1
	}
	if replicator.grpcStreamWindow == 0 {
		replicator.grpcStreamWindow = DefaultReplicationGRPCStreamWindow
	} else if replicator.grpcStreamWindow < 0 {
		replicator.grpcStreamWindow = 1
	} else if replicator.grpcStreamWindow > MaxReplicationGRPCStreamWindow {
		replicator.grpcStreamWindow = MaxReplicationGRPCStreamWindow
	}
	if replicator.grpcLiveBatchMaxCommands == 0 {
		replicator.grpcLiveBatchMaxCommands = DefaultReplicationGRPCLiveBatchMaxCommands
	} else if replicator.grpcLiveBatchMaxCommands < 0 {
		replicator.grpcLiveBatchMaxCommands = 1
	} else if replicator.grpcLiveBatchMaxCommands > MaxReplicationGRPCLiveBatchMaxCommands {
		replicator.grpcLiveBatchMaxCommands = MaxReplicationGRPCLiveBatchMaxCommands
	}
	if replicator.grpcLiveBatchWindow < 0 {
		replicator.grpcLiveBatchWindow = 0
	}
	if replicator.transport == ReplicationTransportGRPCStream {
		parent := options.Context
		if parent == nil {
			parent = context.Background()
		}
		liveCtx, cancel := context.WithCancel(parent)
		replicator.grpcLiveCancel = cancel
		replicator.grpcLiveSession = newReplicationGRPCLiveSession(liveCtx, replicator)
	}
	if replicator.breakerFailures < 0 {
		replicator.breakerFailures = 0
	}
	if replicator.breakerCooldown < 0 {
		replicator.breakerCooldown = 0
	}
	if replicator.breakerFailures > 0 && replicator.breakerCooldown > 0 {
		replicator.breakers = map[string]replicationCircuitBreakerState{}
	}
	if options.AsyncQueueSize > 0 {
		retry := options.AsyncRetryInterval
		if retry <= 0 {
			retry = DefaultReplicationRetryInterval
		}
		attempts := options.AsyncMaxAttempts
		if attempts == 0 {
			attempts = 1
		}
		deadLimit := options.AsyncDeadLetterLimit
		if deadLimit == 0 {
			deadLimit = DefaultReplicationDeadLetterLimit
		}
		if deadLimit < 0 {
			deadLimit = 0
		}
		parent := options.Context
		if parent == nil {
			parent = context.Background()
		}
		ctx, cancel := context.WithCancel(parent)
		maxOutboxJobID := replicator.restoreAsyncOutbox()
		queueSize := options.AsyncQueueSize
		replicator.queue = make(chan replicationJob, queueSize)
		replicator.retry = retry
		replicator.attempts = attempts
		replicator.deadLimit = deadLimit
		replicator.done = make(chan struct{})
		replicator.stopped = make(chan struct{})
		replicator.resume = make(chan struct{})
		replicator.asyncCtx = ctx
		replicator.cancel = cancel
		replicator.queueStats = ReplicationQueueStats{
			Enabled:  true,
			Capacity: queueSize,
			MaxBytes: replicator.maxQueueBytes,
		}
		replicator.queueSeq = maxOutboxJobID
		replicator.outboxRestoreBacklog = maxOutboxJobID != 0
		replicator.refillAsyncOutbox(true)
		go replicator.runAsync(ctx)
	}
	return replicator
}

func (replicator *HTTPReplicator) usesJournalOutbox(journal *CommandJournal) bool {
	return replicator != nil && replicator.queue != nil && replicator.outbox != nil &&
		replicator.outbox.levelDB && replicator.journal == journal && journal != nil
}

func (replicator *HTTPReplicator) LastResult() ReplicationResult {
	if replicator == nil {
		return withReplicationHealth(ReplicationResult{Skipped: true, Reason: "replication is not configured"})
	}
	replicator.mu.RLock()
	defer replicator.mu.RUnlock()
	result := cloneReplicationResult(replicator.last)
	if replicator.queue != nil {
		stats := replicator.queueStatsLocked()
		result.Queue = &stats
	}
	result.DeadLetterCount = len(replicator.deadLetters)
	result.DeadLetters = cloneReplicationDeadLetters(replicator.deadLetters)
	result.CircuitBreakers = replicator.replicationCircuitBreakersLocked()
	return withReplicationHealth(result)
}

func (replicator *HTTPReplicator) restoreAsyncOutbox() uint64 {
	if replicator == nil || replicator.outbox == nil {
		return 0
	}
	// The outbox returns a private snapshot or freshly decoded records.
	replicator.deadSeq, replicator.deadLetters = replicator.outbox.deadLetters()
	return replicator.outbox.maxJobID()
}

func (replicator *HTTPReplicator) refillAsyncOutbox(force bool) {
	if replicator == nil || replicator.queue == nil || replicator.outbox == nil {
		return
	}
	replicator.mu.Lock()
	defer replicator.mu.Unlock()
	if !replicator.outboxRestoreBacklog {
		return
	}
	if !force && len(replicator.queue) > cap(replicator.queue)/2 {
		return
	}
	available := cap(replicator.queue) - len(replicator.queue)
	if available <= 0 {
		return
	}
	jobs, cursor, hasMore := replicator.outbox.jobPage(replicator.outboxRestoreCursor, available)
	for _, job := range jobs {
		if job.enqueuedAt.IsZero() {
			job.enqueuedAt = time.Now().UTC()
		}
		replicator.appendPendingAsyncJobLocked(job)
		replicator.queue <- job
		replicator.queueStats.Enqueued++
	}
	replicator.outboxRestoreCursor = cursor
	replicator.outboxRestoreBacklog = hasMore
}

func (replicator *HTTPReplicator) Close() {
	if replicator == nil {
		return
	}
	replicator.close.Do(func() {
		replicator.mu.Lock()
		replicator.closed = true
		if replicator.queue != nil {
			replicator.queueStats.Closed = true
		}
		replicator.mu.Unlock()
		if replicator.grpcLiveCancel != nil {
			replicator.grpcLiveCancel()
		}
		if replicator.grpcLiveSession != nil {
			replicator.grpcLiveSession.close()
		}
		if replicator.queue != nil {
			replicator.cancel()
			close(replicator.done)
			<-replicator.stopped
		}
	})
}

// CloseWithContext drains asynchronous replication before closing the
// replicator. If ctx expires, the method returns without canceling or dropping
// owned work, allowing a later call to retry the drain.
func (replicator *HTTPReplicator) CloseWithContext(ctx context.Context) error {
	if replicator == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := replicator.waitForAsyncIdle(ctx); err != nil {
		return err
	}
	replicator.Close()
	return nil
}

func (replicator *HTTPReplicator) waitForAsyncIdle(ctx context.Context) error {
	if replicator.queue == nil {
		return nil
	}
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		replicator.mu.RLock()
		idle := len(replicator.queue) == 0 && len(replicator.pending) == 0 &&
			replicator.queueStats.EstimatedInFlightBytes == 0 && !replicator.outboxRestoreBacklog
		replicator.mu.RUnlock()
		if idle {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// PauseAsyncReplication stops the asynchronous worker from starting queued
// jobs. A job already in flight is allowed to finish.
func (replicator *HTTPReplicator) PauseAsyncReplication() error {
	if replicator == nil {
		return ErrAsyncReplicationDisabled
	}
	replicator.mu.Lock()
	defer replicator.mu.Unlock()
	if replicator.queue == nil {
		return ErrAsyncReplicationDisabled
	}
	if replicator.closed {
		return ErrAsyncReplicationClosed
	}
	replicator.paused = true
	replicator.queueStats.Paused = true
	return nil
}

// ResumeAsyncReplication allows the asynchronous worker to continue draining
// queued jobs.
func (replicator *HTTPReplicator) ResumeAsyncReplication() error {
	if replicator == nil {
		return ErrAsyncReplicationDisabled
	}
	replicator.mu.Lock()
	defer replicator.mu.Unlock()
	if replicator.queue == nil {
		return ErrAsyncReplicationDisabled
	}
	if replicator.closed {
		return ErrAsyncReplicationClosed
	}
	if !replicator.paused {
		return nil
	}
	replicator.paused = false
	replicator.queueStats.Paused = false
	close(replicator.resume)
	replicator.resume = make(chan struct{})
	return nil
}

// AsyncReplicationPaused reports whether asynchronous queue delivery is
// currently paused.
func (replicator *HTTPReplicator) AsyncReplicationPaused() bool {
	if replicator == nil {
		return false
	}
	replicator.mu.RLock()
	defer replicator.mu.RUnlock()
	return replicator.queue != nil && replicator.paused
}

func (replicator *HTTPReplicator) ReplicateCommand(ctx context.Context, trie *HatTrie, request CacheCommandRequest, response CacheCommandResponse) ReplicationResult {
	if replicator == nil {
		return withReplicationHealth(ReplicationResult{
			Command: normalizedCommand(request.Command),
			Key:     strings.TrimSpace(request.Key),
			Skipped: true,
			Reason:  "replication is not configured",
		})
	}

	startedAt := time.Now().UTC()
	var result ReplicationResult
	if replicator.queue != nil {
		result = replicator.enqueueReplication(ctx, trie, request, response)
	} else {
		result = replicator.replicateCommand(ctx, trie, request, response)
	}
	result = finishReplicationResult(result, startedAt)
	result = replicator.attachReplicationHealth(result)
	replicator.storeLastResult(result)
	return result
}

// ReplicateCommandWithQuorum performs one direct replication attempt and
// requires the requested number of acknowledgements, including the local
// command result. It is opt-in and cannot provide rollback of a local write
// when remote acknowledgement is insufficient.
func (replicator *HTTPReplicator) ReplicateCommandWithQuorum(ctx context.Context, trie *HatTrie, request CacheCommandRequest, response CacheCommandResponse, required int) (ReplicationResult, error) {
	if required < 1 {
		return ReplicationResult{
			Command: normalizedCommand(request.Command),
			Key:     strings.TrimSpace(request.Key),
			Skipped: true,
			Reason:  "write quorum configuration is invalid",
		}, fmt.Errorf("%w: required=%d", hatReplication.ErrWriteQuorumInvalid, required)
	}
	if replicator == nil {
		return ReplicationResult{
			Command: normalizedCommand(request.Command),
			Key:     strings.TrimSpace(request.Key),
			Skipped: true,
			Reason:  "replication is not configured",
		}, fmt.Errorf("%w: replication is not configured", hatReplication.ErrWriteQuorumInvalid)
	}
	if replicator.queue != nil {
		return ReplicationResult{
			Command: normalizedCommand(request.Command),
			Key:     strings.TrimSpace(request.Key),
			Skipped: true,
			Reason:  hatReplication.ErrWriteQuorumAsynchronous.Error(),
		}, hatReplication.ErrWriteQuorumAsynchronous
	}

	ctx = replicationContext(ctx)
	if err := ctx.Err(); err != nil {
		return ReplicationResult{
			Command: normalizedCommand(request.Command),
			Key:     strings.TrimSpace(request.Key),
			Skipped: true,
			Reason:  err.Error(),
		}, err
	}

	startedAt := time.Now().UTC()
	result, tasks := replicator.planReplication(ctx, trie, request, response)
	if len(tasks) == 0 {
		result = finishReplicationResult(result, startedAt)
		result = replicator.attachReplicationHealth(result)
		replicator.storeLastResult(result)
		return result, fmt.Errorf("%w: %s", hatReplication.ErrWriteQuorumUnsatisfied, result.Reason)
	}
	participants := len(replicator.groupReplicationTasksByTarget(tasks)) + 1
	if required > participants {
		err := fmt.Errorf("%w: required=%d exceeds participants=%d", hatReplication.ErrWriteQuorumInvalid, required, participants)
		result.Reason = err.Error()
		result = finishReplicationResult(result, startedAt)
		result = replicator.attachReplicationHealth(result)
		replicator.storeLastResult(result)
		return result, err
	}
	result = replicator.executeReplicationTasks(ctx, result, tasks)
	acknowledged := 0
	if response.OK {
		acknowledged++
	}
	for _, target := range result.Targets {
		if target.OK {
			acknowledged++
		}
	}
	decision, decisionErr := hatReplication.EvaluateWriteQuorum(len(result.Targets)+1, acknowledged, required)
	if decisionErr == nil || errors.Is(decisionErr, hatReplication.ErrWriteQuorumUnsatisfied) {
		result.Quorum = &decision
	}
	if decisionErr != nil {
		result.Reason = decisionErr.Error()
	}
	result = finishReplicationResult(result, startedAt)
	result = replicator.attachReplicationHealth(result)
	replicator.storeLastResult(result)
	return result, decisionErr
}

func (replicator *HTTPReplicator) replicatePlannedBatchWithQuorum(ctx context.Context, planned plannedReplicationBatch, required int) (ReplicationResult, error) {
	if required < 1 {
		return ReplicationResult{
			Command: "BATCH",
			Skipped: true,
			Reason:  "write quorum configuration is invalid",
		}, fmt.Errorf("%w: required=%d", hatReplication.ErrWriteQuorumInvalid, required)
	}
	if replicator == nil {
		return ReplicationResult{
			Command: "BATCH",
			Skipped: true,
			Reason:  "replication is not configured",
		}, fmt.Errorf("%w: replication is not configured", hatReplication.ErrWriteQuorumInvalid)
	}
	if replicator.queue != nil {
		return ReplicationResult{
			Command: "BATCH",
			Skipped: true,
			Reason:  hatReplication.ErrWriteQuorumAsynchronous.Error(),
		}, hatReplication.ErrWriteQuorumAsynchronous
	}

	ctx = replicationContext(ctx)
	if err := ctx.Err(); err != nil {
		return ReplicationResult{
			Command: "BATCH",
			Skipped: true,
			Reason:  err.Error(),
		}, err
	}

	startedAt := time.Now().UTC()
	result, tasks := aggregatePlannedReplication(planned)
	if len(tasks) == 0 {
		result = finishReplicationResult(result, startedAt)
		result = replicator.attachReplicationHealth(result)
		replicator.storeLastResult(result)
		return result, fmt.Errorf("%w: %s", hatReplication.ErrWriteQuorumUnsatisfied, result.Reason)
	}
	participants := len(replicator.groupReplicationTasksByTarget(tasks)) + 1
	if required > participants {
		err := fmt.Errorf("%w: required=%d exceeds participants=%d", hatReplication.ErrWriteQuorumInvalid, required, participants)
		result.Reason = err.Error()
		result = finishReplicationResult(result, startedAt)
		result = replicator.attachReplicationHealth(result)
		replicator.storeLastResult(result)
		return result, err
	}
	result = replicator.executeReplicationTasks(ctx, result, tasks)
	acknowledged := 1
	for _, target := range result.Targets {
		if target.OK {
			acknowledged++
		}
	}
	decision, decisionErr := hatReplication.EvaluateWriteQuorum(len(result.Targets)+1, acknowledged, required)
	if decisionErr == nil || errors.Is(decisionErr, hatReplication.ErrWriteQuorumUnsatisfied) {
		result.Quorum = &decision
	}
	if decisionErr != nil {
		result.Reason = decisionErr.Error()
	}
	result = finishReplicationResult(result, startedAt)
	result = replicator.attachReplicationHealth(result)
	replicator.storeLastResult(result)
	return result, decisionErr
}

func (replicator *HTTPReplicator) replicatePlannedBatch(ctx context.Context, planned plannedReplicationBatch) ReplicationResult {
	if replicator == nil {
		return withReplicationHealth(ReplicationResult{
			Command: "BATCH",
			Skipped: true,
			Reason:  "replication is not configured",
		})
	}
	startedAt := time.Now().UTC()
	result := replicator.replicatePlannedBatchTasks(ctx, planned)
	result = finishReplicationResult(result, startedAt)
	result = replicator.attachReplicationHealth(result)
	replicator.storeLastResult(result)
	return result
}

func (replicator *HTTPReplicator) SyncAll(ctx context.Context, trie *HatTrie, prefix string) ReplicationResult {
	if replicator == nil {
		return withReplicationHealth(ReplicationResult{
			Command: "SYNC",
			Key:     prefix,
			Skipped: true,
			Reason:  "replication is not configured",
		})
	}

	startedAt := time.Now().UTC()
	result := finishReplicationResult(replicator.syncAll(ctx, trie, prefix), startedAt)
	result = replicator.attachReplicationHealth(result)
	replicator.storeLastResult(result)
	return result
}

func (replicator *HTTPReplicator) replicateCommand(ctx context.Context, trie *HatTrie, request CacheCommandRequest, response CacheCommandResponse) ReplicationResult {
	if replicator.transport == ReplicationTransportGRPCStream && replicator.grpcLiveSession != nil {
		return replicator.replicateLiveCommand(ctx, trie, request, response)
	}
	result, tasks := replicator.planReplication(ctx, trie, request, response)
	if len(tasks) == 0 {
		return result
	}
	return replicator.executeReplicationTasks(ctx, result, tasks)
}

func (replicator *HTTPReplicator) replicateLiveCommand(ctx context.Context, trie *HatTrie, request CacheCommandRequest, response CacheCommandResponse) ReplicationResult {
	if replicator.grpcLiveBatchMaxCommands != 1 {
		return replicator.replicateBatchedLiveCommand(ctx, trie, request, response)
	}
	if trie == nil {
		return ReplicationResult{
			Command: normalizedCommand(request.Command),
			Key:     strings.TrimSpace(request.Key),
			Skipped: true,
			Reason:  "trie is not configured",
		}
	}
	result, kind, targets, ok := replicator.planReplicationTargets(ctx, request, response)
	if !ok {
		return result
	}
	payload, ok := replicationCommandPayload(trie, result.Key, kind)
	if !ok {
		result.Skipped = true
		result.Reason = "no local value to replicate"
		return result
	}
	if len(targets) == 1 {
		if direct, handled := replicator.executeSingleLiveReplicationTask(ctx, result, replicationTask{target: targets[0], payload: payload}); handled {
			return direct
		}
	}
	_, tasks := replicator.tasksForReplicationPayload(result, targets, payload)
	return replicator.executeReplicationTasks(ctx, result, tasks)
}

func (replicator *HTTPReplicator) replicateBatchedLiveCommand(ctx context.Context, trie *HatTrie, request CacheCommandRequest, response CacheCommandResponse) ReplicationResult {
	if trie == nil {
		return ReplicationResult{
			Command: normalizedCommand(request.Command),
			Key:     strings.TrimSpace(request.Key),
			Skipped: true,
			Reason:  "trie is not configured",
		}
	}
	result, kind, targets, ok := replicator.planLiveReplicationTargets(ctx, request, response)
	if !ok {
		return result
	}
	payload, ok := replicationCommandPayload(trie, result.Key, kind)
	if !ok {
		result.Skipped = true
		result.Reason = "no local value to replicate"
		return result
	}
	if len(targets.multiple) == 0 {
		if direct, handled := replicator.executeSingleLiveReplicationTaskWithFingerprint(ctx, result, replicationTask{target: targets.single, payload: payload}, targets.fingerprint); handled {
			return direct
		}
		tasks := make([]replicationTask, 0, 1)
		tasks = replicator.appendReplicationTasksForTargetsWithFingerprint(tasks, []TopologyNode{targets.single}, payload, targets.fingerprint)
		return replicator.executeReplicationTasks(ctx, result, tasks)
	}
	tasks := make([]replicationTask, 0, len(targets.multiple))
	tasks = replicator.appendReplicationTasksForTargetsWithFingerprint(tasks, targets.multiple, payload, targets.fingerprint)
	return replicator.executeReplicationTasks(ctx, result, tasks)
}

func (replicator *HTTPReplicator) replicatePlannedBatchTasks(ctx context.Context, planned plannedReplicationBatch) ReplicationResult {
	result, tasks := aggregatePlannedReplication(planned)
	if len(tasks) == 0 {
		return result
	}
	if replicator.queue != nil {
		return replicator.enqueueReplicationTasks(result, tasks)
	}
	return replicator.executeReplicationTasks(replicationContext(ctx), result, tasks)
}

func (replicator *HTTPReplicator) enqueueReplication(ctx context.Context, trie *HatTrie, request CacheCommandRequest, response CacheCommandResponse) ReplicationResult {
	if replicator.asyncClosed() {
		replicator.recordAsyncDropped()
		return ReplicationResult{
			Command: normalizedCommand(request.Command),
			Key:     strings.TrimSpace(request.Key),
			Skipped: true,
			Reason:  "replication queue is closed",
		}
	}
	result, tasks := replicator.planReplication(ctx, trie, request, response)
	if len(tasks) == 0 {
		return result
	}
	return replicator.enqueueReplicationTasks(result, tasks)
}

func (replicator *HTTPReplicator) enqueueReplicationTasks(result ReplicationResult, tasks []replicationTask) ReplicationResult {
	return replicator.enqueueReplicationJob(replicationJob{result: result, tasks: tasks})
}

func (replicator *HTTPReplicator) replicateJournalJob(ctx context.Context, job replicationJob) ReplicationResult {
	if replicator == nil {
		return withReplicationHealth(ReplicationResult{Skipped: true, Reason: "replication is not configured"})
	}
	startedAt := time.Now().UTC()
	result := replicator.enqueueReplicationJob(job)
	result = finishReplicationResult(result, startedAt)
	result = replicator.attachReplicationHealth(result)
	replicator.storeLastResult(result)
	return result
}

func (replicator *HTTPReplicator) enqueueReplicationJob(job replicationJob) ReplicationResult {
	result := cloneReplicationResult(job.result)
	tasks := job.tasks
	if len(tasks) == 0 {
		return result
	}
	journalBacked := job.journalSeq != 0
	if replicator.asyncClosed() && !journalBacked {
		result.Queued = false
		result.Skipped = true
		result.Reason = "replication queue is closed"
		result.Targets = nil
		replicator.recordAsyncDroppedForTasks(tasks)
		return result
	}
	result.Queued = true
	result.Targets = replicator.plannedReplicationTargets(tasks)
	job.result = cloneReplicationResult(result)
	if replicator.asyncClosed() && !journalBacked {
		result.Queued = false
		result.Skipped = true
		result.Reason = "replication queue is closed"
		result.Targets = nil
		replicator.recordAsyncDroppedForTasks(tasks)
		return result
	}
	if journalBacked {
		if job.enqueuedAt.IsZero() {
			job.enqueuedAt = time.Now().UTC()
		}
	} else {
		replicator.reserveAsyncJob(&job)
	}
	if err := replicator.persistAsyncJob(job); err != nil {
		replicator.unreserveAsyncJob(job.id)
		result.Queued = false
		result.Skipped = true
		result.Reason = "replication outbox write failed: " + err.Error()
		result.Targets = nil
		replicator.recordAsyncDroppedForTasks(tasks)
		return result
	}
	replicator.observeAsyncJob(job)
	if replicator.asyncClosed() {
		result.Reason = "replication queue is closed; job retained in durable journal backlog"
		return result
	}
	restore, admitted := replicator.prepareAsyncJobForQueue(job)
	if !admitted {
		if journalBacked {
			replicator.markAsyncOutboxBacklog()
			result.Reason = "replication queue byte budget is full; job retained in durable journal backlog"
			return result
		}
		replicator.unreserveAsyncJob(job.id)
		replicator.deleteAsyncJob(job.id)
		result.Queued = false
		result.Skipped = true
		result.Reason = "replication queue byte budget is full"
		result.Targets = nil
		replicator.recordAsyncDroppedForTasks(tasks)
		return result
	}
	if restore {
		return result
	}
	select {
	case replicator.queue <- job:
		replicator.recordAsyncEnqueued()
		return result
	case <-replicator.done:
		replicator.unreserveAsyncJob(job.id)
		replicator.deleteAsyncJob(job.id)
		result.Queued = false
		result.Skipped = true
		result.Reason = "replication queue is closed"
		result.Targets = nil
		replicator.recordAsyncDroppedForTasks(tasks)
		return result
	default:
		replicator.unreserveAsyncJob(job.id)
		if journalBacked {
			replicator.markAsyncOutboxBacklog()
			result.Reason = "replication queue is full; job retained in durable journal backlog"
			return result
		}
		replicator.deleteAsyncJob(job.id)
		result.Queued = false
		result.Skipped = true
		result.Reason = "replication queue is full"
		result.Targets = nil
		replicator.recordAsyncDroppedForTasks(tasks)
		return result
	}
}

func (replicator *HTTPReplicator) reserveJournalOutboxID() uint64 {
	if replicator == nil {
		return 0
	}
	replicator.mu.Lock()
	defer replicator.mu.Unlock()
	if replicator.queueSeq == ^uint64(0) {
		return 0
	}
	replicator.queueSeq++
	return replicator.queueSeq
}

func (replicator *HTTPReplicator) markAsyncOutboxBacklog() {
	if replicator == nil {
		return
	}
	replicator.mu.Lock()
	replicator.outboxRestoreBacklog = true
	replicator.mu.Unlock()
}

func (planned *plannedReplicationBatch) add(result ReplicationResult, tasks []replicationTask) {
	if planned == nil {
		return
	}
	planned.seen = true
	planned.last = result
	if len(tasks) == 0 {
		if result.Reason != "command is not replicated" {
			planned.entries++
		}
		return
	}
	planned.entries++
	planned.tasks = append(planned.tasks, tasks...)
}

func aggregatePlannedReplication(planned plannedReplicationBatch) (ReplicationResult, []replicationTask) {
	result := ReplicationResult{
		Command: "BATCH",
		Entries: planned.entries,
	}
	if !planned.seen {
		result.Skipped = true
		result.Reason = "command is not replicated"
		return result, nil
	}
	if len(planned.tasks) == 0 {
		result.Skipped = true
		result.Reason = planned.last.Reason
		return result, nil
	}
	return result, planned.tasks
}

func (replicator *HTTPReplicator) asyncClosed() bool {
	if replicator == nil {
		return true
	}
	replicator.mu.RLock()
	defer replicator.mu.RUnlock()
	return replicator.closed || (replicator.asyncCtx != nil && replicator.asyncCtx.Err() != nil)
}

func (replicator *HTTPReplicator) markAsyncClosed() {
	if replicator == nil || replicator.queue == nil {
		return
	}
	replicator.mu.Lock()
	defer replicator.mu.Unlock()
	replicator.closed = true
	replicator.queueStats.Closed = true
}

func (replicator *HTTPReplicator) waitForAsyncResume(ctx context.Context) bool {
	for {
		replicator.mu.RLock()
		paused := replicator.paused
		resume := replicator.resume
		replicator.mu.RUnlock()
		if !paused {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-replicator.done:
			return false
		case <-resume:
		}
	}
}

func (replicator *HTTPReplicator) recordAsyncEnqueued() {
	if replicator == nil || replicator.queue == nil {
		return
	}
	replicator.mu.Lock()
	defer replicator.mu.Unlock()
	replicator.queueStats.Enqueued++
}

func (replicator *HTTPReplicator) reserveAsyncJob(job *replicationJob) {
	if replicator == nil || job == nil || replicator.queue == nil {
		return
	}
	now := time.Now().UTC()
	replicator.mu.Lock()
	defer replicator.mu.Unlock()
	replicator.queueSeq++
	job.id = replicator.queueSeq
	job.enqueuedAt = now
}

func (replicator *HTTPReplicator) prepareAsyncJobForQueue(job replicationJob) (restore, admitted bool) {
	if replicator == nil || replicator.queue == nil {
		return false, true
	}
	if replicator.maxQueueBytes == 0 {
		replicator.mu.Lock()
		replicator.appendPendingAsyncJobLocked(job)
		restore := replicator.outboxRestoreBacklog || job.id <= replicator.outboxRestoreCursor
		replicator.mu.Unlock()
		return restore, true
	}
	replicator.mu.Lock()
	defer replicator.mu.Unlock()
	if replicator.pendingAsyncJobLocked(job.id) {
		return replicator.outboxRestoreBacklog || job.id <= replicator.outboxRestoreCursor, true
	}
	estimatedBytes := replicationJobEstimatedBytes(job)
	if !replicator.asyncQueueBytesAvailableLocked(estimatedBytes) {
		return false, false
	}
	replicator.appendNewPendingAsyncJobLocked(&job, estimatedBytes)
	return replicator.outboxRestoreBacklog || job.id <= replicator.outboxRestoreCursor, true
}

func (replicator *HTTPReplicator) pendingAsyncJobLocked(id uint64) bool {
	// Reservations can arrive out of order, including during restore.
	// A removed maximum only makes this bound more conservative.
	return id <= replicator.pendingIDUpper && replicator.pendingIndexLocked(id) >= 0
}

func (replicator *HTTPReplicator) pendingIndexLocked(id uint64) int {
	slots := replicator.pending[:cap(replicator.pending)]
	end := replicator.pendingHead + len(replicator.pending)
	for i := replicator.pendingHead; i < min(end, len(slots)); i++ {
		if slots[i].id == id {
			return i
		}
	}
	for i := 0; i < end-len(slots); i++ {
		if slots[i].id == id {
			return i
		}
	}
	return -1
}

func (replicator *HTTPReplicator) asyncQueueBytesAvailableLocked(additional uint64) bool {
	if replicator.maxQueueBytes == 0 {
		return true
	}
	used := addReplicationByteEstimate(replicator.queueStats.EstimatedQueuedBytes, replicator.queueStats.EstimatedInFlightBytes)
	if used > replicator.maxQueueBytes {
		return false
	}
	return additional <= replicator.maxQueueBytes-used
}

func replicationJobTargetIDs(tasks []replicationTask) []string {
	targets := make([]string, 0, len(tasks))
	for _, task := range tasks {
		if task.target.ID != "" {
			targets = append(targets, task.target.ID)
		}
	}
	return targets
}

const (
	replicationJobResidentOverheadBytes  = uint64(128)
	replicationTaskResidentOverheadBytes = uint64(64)
)

func replicationJobEstimatedBytes(job replicationJob) uint64 {
	estimate := replicationJobResidentOverheadBytes
	estimate = addReplicationByteEstimate(estimate, uint64(len(job.result.Key)))
	for _, task := range job.tasks {
		estimate = addReplicationByteEstimate(estimate, replicationTaskResidentOverheadBytes)
		payloadBytes := task.payloadBytes
		if payloadBytes <= 0 {
			estimate = addReplicationByteEstimate(estimate, replicationCommandRequestResidentBytes(task.payload))
		} else {
			estimate = addReplicationByteEstimate(estimate, uint64(payloadBytes))
		}
		estimate = addReplicationByteEstimate(estimate, uint64(len(task.target.ID)))
		estimate = addReplicationByteEstimate(estimate, uint64(len(task.target.Address)))
	}
	return estimate
}

func addReplicationByteEstimate(total, value uint64) uint64 {
	if ^uint64(0)-total < value {
		return ^uint64(0)
	}
	return total + value
}

func replicationCommandRequestResidentBytes(payload CacheCommandRequest) uint64 {
	estimate := uint64(64)
	estimate = addReplicationByteEstimate(estimate, uint64(len(payload.Command)))
	estimate = addReplicationByteEstimate(estimate, uint64(len(payload.Key)))
	estimate = addReplicationByteEstimate(estimate, uint64(len(payload.Value)))
	estimate = addReplicationByteEstimate(estimate, uint64(len(payload.Subkey)))
	estimate = addReplicationByteEstimate(estimate, uint64(len(payload.BinaryValue)))
	for _, value := range payload.Values {
		estimate = addReplicationByteEstimate(estimate, replicationCommandValueResidentBytes(value))
	}
	for key, value := range payload.Pairs {
		estimate = addReplicationByteEstimate(estimate, uint64(len(key)))
		estimate = addReplicationByteEstimate(estimate, replicationCommandValueResidentBytes(value))
	}
	for _, nested := range payload.Batch {
		estimate = addReplicationByteEstimate(estimate, replicationCommandRequestResidentBytes(nested))
	}
	if payload.Priority != nil {
		estimate = addReplicationByteEstimate(estimate, 8)
	}
	if payload.TTLSeconds != nil {
		estimate = addReplicationByteEstimate(estimate, 8)
	}
	if payload.UnixSeconds != nil {
		estimate = addReplicationByteEstimate(estimate, 8)
	}
	return estimate
}

func replicationCommandValueResidentBytes(value any) uint64 {
	switch typed := value.(type) {
	case string:
		return uint64(len(typed))
	case []byte:
		return uint64(len(typed))
	case []string:
		var estimate uint64
		for _, item := range typed {
			estimate = addReplicationByteEstimate(estimate, uint64(len(item)))
		}
		return estimate
	default:
		return 8
	}
}

func (replicator *HTTPReplicator) appendPendingAsyncJobLocked(job replicationJob) {
	if !replicator.pendingAsyncJobLocked(job.id) {
		replicator.appendNewPendingAsyncJobLocked(&job, replicationJobEstimatedBytes(job))
	}
}

// The caller checked that the ID is absent under the same lock. Charge
// exactly the estimate used for admission, including for nested payloads.
func (replicator *HTTPReplicator) appendNewPendingAsyncJobLocked(job *replicationJob, estimatedBytes uint64) {
	meta := replicationQueueMeta{
		id:             job.id,
		key:            job.result.Key,
		targets:        replicationJobTargetIDs(job.tasks),
		enqueuedAt:     job.enqueuedAt,
		estimatedBytes: estimatedBytes,
	}
	pending := replicator.pending
	if len(pending) == 0 || job.id > replicator.pendingIDUpper {
		replicator.pendingIDUpper = job.id
	}
	if len(pending) == cap(pending) {
		// Growth gives us a distinct backing array. Unwrap the old jobs
		// into it without allocating another temporary slice.
		replicator.pending = append(pending, meta)
		if head := replicator.pendingHead; head != 0 {
			n := copy(replicator.pending, pending[head:])
			copy(replicator.pending[n:], pending[:head])
			replicator.pendingHead = 0
		}
	} else {
		tail := replicator.pendingHead + len(pending)
		if tail >= cap(pending) {
			tail -= cap(pending)
		}
		pending[:cap(pending)][tail] = meta
		replicator.pending = pending[:len(pending)+1]
	}
	replicator.queueStats.EstimatedQueuedBytes = addReplicationByteEstimate(replicator.queueStats.EstimatedQueuedBytes, estimatedBytes)
}

func (replicator *HTTPReplicator) persistAsyncJob(job replicationJob) error {
	if replicator == nil || replicator.outbox == nil {
		return nil
	}
	return replicator.outbox.putJob(job)
}

func (replicator *HTTPReplicator) deleteAsyncJob(id uint64) {
	if replicator == nil || replicator.outbox == nil || id == 0 {
		return
	}
	_ = replicator.outbox.deleteJob(id)
}

func (replicator *HTTPReplicator) completeAsyncJob(id uint64, journalSequence uint64, deadSeq uint64, deadLetters []ReplicationDeadLetter, updateDeadLetters bool) {
	if replicator == nil || replicator.outbox == nil || id == 0 {
		return
	}
	_ = replicator.outbox.completeJournalJob(id, journalSequence, deadSeq, deadLetters, updateDeadLetters)
}

func (replicator *HTTPReplicator) unreserveAsyncJob(id uint64) {
	if replicator == nil || id == 0 {
		return
	}
	replicator.mu.Lock()
	defer replicator.mu.Unlock()
	replicator.removePendingLocked(id)
}

func (replicator *HTTPReplicator) markAsyncDequeued(job replicationJob) {
	if replicator == nil || replicator.queue == nil {
		return
	}
	now := time.Now().UTC()
	replicator.mu.Lock()
	defer replicator.mu.Unlock()
	estimatedBytes := replicator.removePendingLocked(job.id)
	if estimatedBytes == 0 {
		estimatedBytes = replicationJobEstimatedBytes(job)
	}
	replicator.queueStats.EstimatedInFlightBytes = estimatedBytes
	replicator.queueStats.InFlightStartedAt = cloneTimePtr(&now)
	replicator.queueStats.InFlightKey = job.result.Key
}

func (replicator *HTTPReplicator) clearAsyncInFlight(job replicationJob) {
	if replicator == nil || replicator.queue == nil {
		return
	}
	replicator.mu.Lock()
	defer replicator.mu.Unlock()
	if replicator.queueStats.InFlightKey == job.result.Key {
		replicator.queueStats.EstimatedInFlightBytes = 0
		replicator.queueStats.InFlightStartedAt = nil
		replicator.queueStats.InFlightAgeMillis = 0
		replicator.queueStats.InFlightKey = ""
	}
}

func (replicator *HTTPReplicator) removePendingLocked(id uint64) uint64 {
	idx := replicator.pendingIndexLocked(id)
	if idx < 0 {
		return 0
	}
	slots := replicator.pending[:cap(replicator.pending)]
	charge := slots[idx].estimatedBytes
	head := replicator.pendingHead
	end := head + len(replicator.pending)
	// Close a cancellation gap within one contiguous run. A FIFO pop
	// advances the head without moving any remaining metadata.
	if idx >= head && (end > len(slots) || idx-head <= end-1-idx) {
		copy(slots[head+1:idx+1], slots[head:idx])
		slots[head] = replicationQueueMeta{}
		replicator.pendingHead++
		if replicator.pendingHead == len(slots) || len(replicator.pending) == 1 {
			replicator.pendingHead = 0
		}
	} else {
		if end > len(slots) {
			end -= len(slots)
		}
		copy(slots[idx:end-1], slots[idx+1:end])
		slots[end-1] = replicationQueueMeta{}
	}
	replicator.pending = replicator.pending[:len(replicator.pending)-1]
	replicator.queueStats.EstimatedQueuedBytes -= min(charge, replicator.queueStats.EstimatedQueuedBytes)
	return charge
}

func (replicator *HTTPReplicator) recordAsyncDropped() {
	if replicator == nil || replicator.queue == nil {
		return
	}
	replicator.mu.Lock()
	defer replicator.mu.Unlock()
	replicator.queueStats.Dropped++
}

func (replicator *HTTPReplicator) recordAsyncDroppedForTasks(tasks []replicationTask) {
	if replicator == nil || replicator.queue == nil {
		return
	}
	replicator.mu.Lock()
	defer replicator.mu.Unlock()
	replicator.queueStats.Dropped++
	if len(tasks) == 0 {
		return
	}
	if replicator.queueStats.DroppedByTarget == nil {
		replicator.queueStats.DroppedByTarget = map[string]uint64{}
	}
	for _, task := range tasks {
		if task.target.ID != "" {
			replicator.queueStats.DroppedByTarget[task.target.ID]++
		}
	}
}

func (replicator *HTTPReplicator) recordAsyncAttempt(job replicationJob, result ReplicationResult, retried bool) {
	if replicator == nil || replicator.queue == nil {
		return
	}
	replicator.mu.Lock()
	defer replicator.mu.Unlock()
	sequence := replicationJobSequence(job)
	refreshAll := replicator.prepareReplicationLagLocked(sequence)
	replicator.queueStats.Attempts += uint64(len(result.Targets))
	for _, target := range result.Targets {
		if target.OK {
			replicator.queueStats.Successes++
			if target.Node != "" && sequence > 0 {
				if replicator.queueStats.LastAcknowledgedSequenceByTarget == nil {
					replicator.queueStats.LastAcknowledgedSequenceByTarget = map[string]uint64{}
				}
				if sequence > replicator.queueStats.LastAcknowledgedSequenceByTarget[target.Node] {
					replicator.queueStats.LastAcknowledgedSequenceByTarget[target.Node] = sequence
					if !refreshAll {
						replicator.queueStats.ReplicationLagByTarget[target.Node] = replicator.queueStats.SourceSequence - sequence
					}
				}
			}
		} else {
			replicator.queueStats.Failures++
			if target.Node != "" {
				if replicator.queueStats.FailuresByTarget == nil {
					replicator.queueStats.FailuresByTarget = map[string]uint64{}
				}
				replicator.queueStats.FailuresByTarget[target.Node]++
			}
		}
	}
	if retried {
		now := time.Now().UTC()
		replicator.queueStats.Retried++
		replicator.queueStats.LastRetryAt = cloneTimePtr(&now)
		replicator.queueStats.LastRetryKey = result.Key
	}
	if refreshAll {
		replicator.refreshReplicationLagLocked()
	}
}

func (replicator *HTTPReplicator) observeAsyncJob(job replicationJob) {
	if replicator == nil || replicator.queue == nil {
		return
	}
	sequence := replicationJobSequence(job)
	if sequence == 0 {
		return
	}
	replicator.mu.Lock()
	defer replicator.mu.Unlock()
	refreshAll := replicator.prepareReplicationLagLocked(sequence)
	for _, target := range job.tasks {
		if target.target.ID == "" {
			continue
		}
		if replicator.queueStats.LastAcknowledgedSequenceByTarget == nil {
			replicator.queueStats.LastAcknowledgedSequenceByTarget = map[string]uint64{}
		}
		if _, ok := replicator.queueStats.LastAcknowledgedSequenceByTarget[target.target.ID]; !ok {
			replicator.queueStats.LastAcknowledgedSequenceByTarget[target.target.ID] = 0
			if !refreshAll {
				replicator.queueStats.ReplicationLagByTarget[target.target.ID] = replicator.queueStats.SourceSequence
			}
		}
	}
	if refreshAll {
		replicator.refreshReplicationLagLocked()
	}
}

// A source advance changes every lag. Otherwise an initialized lag map
// needs updates only for newly observed or advancing targets.
func (replicator *HTTPReplicator) prepareReplicationLagLocked(sequence uint64) (refreshAll bool) {
	if sequence > replicator.queueStats.SourceSequence {
		replicator.queueStats.SourceSequence = sequence
		return true
	}
	return replicator.queueStats.ReplicationLagByTarget == nil
}

func (replicator *HTTPReplicator) refreshReplicationLagLocked() {
	if replicator == nil {
		return
	}
	if len(replicator.queueStats.LastAcknowledgedSequenceByTarget) == 0 {
		replicator.queueStats.ReplicationLagByTarget = nil
		return
	}
	if replicator.queueStats.ReplicationLagByTarget == nil {
		replicator.queueStats.ReplicationLagByTarget = make(map[string]uint64, len(replicator.queueStats.LastAcknowledgedSequenceByTarget))
	}
	for target, acknowledged := range replicator.queueStats.LastAcknowledgedSequenceByTarget {
		lag := uint64(0)
		if replicator.queueStats.SourceSequence > acknowledged {
			lag = replicator.queueStats.SourceSequence - acknowledged
		}
		replicator.queueStats.ReplicationLagByTarget[target] = lag
	}
}

func replicationJobSequence(job replicationJob) uint64 {
	sequence := uint64(0)
	for i := range job.tasks {
		candidate := replicationSequenceFromPairs(job.tasks[i].payload.Pairs)
		if candidate > sequence {
			sequence = candidate
		}
	}
	return sequence
}

func (replicator *HTTPReplicator) recordDeadLetter(result ReplicationResult, attempts uint) (uint64, []ReplicationDeadLetter, bool) {
	if replicator == nil || replicator.queue == nil || replicator.deadLimit <= 0 {
		return 0, nil, false
	}
	failures := 0
	for i := range result.Targets {
		if !result.Targets[i].OK {
			failures++
		}
	}
	if failures == 0 {
		return 0, nil, false
	}
	// Retain only the failed targets, even when a large fan-out has one failure.
	failedTargets := make([]ReplicationTargetResult, 0, failures)
	if failures == len(result.Targets) {
		failedTargets = append(failedTargets, result.Targets...)
	} else {
		for i := range result.Targets {
			if !result.Targets[i].OK {
				failedTargets = append(failedTargets, result.Targets[i])
			}
		}
	}
	failedAt := time.Now().UTC()
	replicator.mu.Lock()
	defer replicator.mu.Unlock()
	replicator.deadSeq++
	deadLetter := ReplicationDeadLetter{
		ID:       replicator.deadSeq,
		Command:  result.Command,
		Key:      result.Key,
		FailedAt: cloneTimePtr(&failedAt),
		Attempts: attempts,
		Reason:   replicationDeadLetterReason(failedTargets),
		Targets:  failedTargets,
	}
	replicator.deadLetters = append(replicator.deadLetters, deadLetter)
	if len(replicator.deadLetters) > replicator.deadLimit {
		copy(replicator.deadLetters, replicator.deadLetters[len(replicator.deadLetters)-replicator.deadLimit:])
		replicator.deadLetters = replicator.deadLetters[:replicator.deadLimit]
	}
	return replicator.deadSeq, cloneReplicationDeadLetters(replicator.deadLetters), true
}

func replicationDeadLetterReason(targets []ReplicationTargetResult) string {
	for _, target := range targets {
		if target.Error != "" {
			return target.Error
		}
		if target.Status != 0 {
			return fmt.Sprintf("target returned HTTP %d", target.Status)
		}
	}
	return "replication target delivery failed"
}

func (replicator *HTTPReplicator) queueStatsLocked() ReplicationQueueStats {
	stats := cloneReplicationQueueStats(replicator.queueStats)
	now := time.Now().UTC()
	if replicator.queue != nil {
		stats.Depth = len(replicator.queue)
		stats.Capacity = cap(replicator.queue)
		stats.DurableBacklog = replicator.outboxRestoreBacklog
	}
	stats.VectorClock = replicator.replicationVectorClockLocked(stats)
	if len(replicator.pending) > 0 {
		oldest := replicator.pending[:cap(replicator.pending)][replicator.pendingHead]
		stats.OldestQueuedAt = cloneTimePtr(&oldest.enqueuedAt)
		stats.OldestQueuedAgeMillis = now.Sub(oldest.enqueuedAt).Milliseconds()
		stats.OldestQueuedKey = oldest.key
		stats.OldestQueuedTargets = append([]string(nil), oldest.targets...)
	}
	if stats.InFlightStartedAt != nil {
		stats.InFlightAgeMillis = now.Sub(*stats.InFlightStartedAt).Milliseconds()
	}
	if stats.LastRetryAt != nil {
		stats.LastRetryAgeMillis = now.Sub(*stats.LastRetryAt).Milliseconds()
	}
	return stats
}

func (replicator *HTTPReplicator) replicationVectorClockLocked(stats ReplicationQueueStats) map[string]uint64 {
	if replicator == nil {
		return nil
	}
	// Only immutable node IDs enter the caller-owned clock.
	topology, _ := replicator.topology.replicationRoutingGeneration()
	self := replicator.self
	if self == "" {
		self = topology.Self
	}
	// Normalized topology IDs are unique. Count only IDs absent from the
	// acknowledgments, which may also contain targets removed from topology.
	acks := stats.LastAcknowledgedSequenceByTarget
	capacity := len(acks)
	selfSequence, acknowledged := acks[self]
	if self != "" && !acknowledged {
		capacity++
	}
	for i := range topology.Nodes {
		id := topology.Nodes[i].ID
		if id != "" && id != self {
			if _, ok := acks[id]; !ok {
				capacity++
			}
		}
	}
	if capacity == 0 {
		return nil
	}
	clock := make(map[string]uint64, capacity)
	// Write each key once. Updating a full small map can cause it to grow.
	if self != "" {
		clock[self] = max(stats.SourceSequence, selfSequence)
	}
	for target, sequence := range acks {
		if target != self || self == "" {
			clock[target] = sequence
		}
	}
	if len(clock) == capacity {
		return clock
	}
	for i := range topology.Nodes {
		id := topology.Nodes[i].ID
		if _, exists := clock[id]; !exists && id != "" {
			clock[id] = 0
		}
	}
	return clock
}

func (replicator *HTTPReplicator) planReplication(ctx context.Context, trie *HatTrie, request CacheCommandRequest, response CacheCommandResponse) (ReplicationResult, []replicationTask) {
	if trie == nil {
		result := ReplicationResult{
			Command: normalizedCommand(request.Command),
			Key:     strings.TrimSpace(request.Key),
			Skipped: true,
			Reason:  "trie is not configured",
		}
		return result, nil
	}
	result, kind, targets, ok := replicator.planReplicationTargets(ctx, request, response)
	if !ok {
		return result, nil
	}

	payload, ok := replicationCommandPayload(trie, result.Key, kind)
	if !ok {
		result.Skipped = true
		result.Reason = "no local value to replicate"
		return result, nil
	}
	return replicator.tasksForReplicationPayload(result, targets, payload)
}

func (replicator *HTTPReplicator) planReplicationLocked(ctx context.Context, trie *HatTrie, request CacheCommandRequest, response CacheCommandResponse) (ReplicationResult, []replicationTask) {
	if trie == nil {
		result := ReplicationResult{
			Command: normalizedCommand(request.Command),
			Key:     strings.TrimSpace(request.Key),
			Skipped: true,
			Reason:  "trie is not configured",
		}
		return result, nil
	}
	result, kind, targets, ok := replicator.planReplicationTargets(ctx, request, response)
	if !ok {
		return result, nil
	}

	payload, ok := replicationCommandPayloadLocked(trie, result.Key, kind)
	if !ok {
		result.Skipped = true
		result.Reason = "no local value to replicate"
		return result, nil
	}
	return replicator.tasksForReplicationPayload(result, targets, payload)
}

func (replicator *HTTPReplicator) planReplicationTargets(ctx context.Context, request CacheCommandRequest, response CacheCommandResponse) (ReplicationResult, replicationPayloadKind, []TopologyNode, bool) {
	ctx = replicationContext(ctx)
	command := normalizedCommand(request.Command)
	key := strings.TrimSpace(request.Key)
	result := ReplicationResult{Command: command, Key: key}
	if replicator == nil {
		result.Skipped = true
		result.Reason = "replication is not configured"
		return result, replicationPayloadNone, nil, false
	}
	if err := ctx.Err(); err != nil {
		result.Skipped = true
		result.Reason = err.Error()
		return result, replicationPayloadNone, nil, false
	}
	kind := replicationPayloadKindFor(request, response)
	if kind == replicationPayloadNone {
		result.Skipped = true
		result.Reason = "command is not replicated"
		return result, kind, nil, false
	}
	if !replicator.replicationKeyAllowed(key) {
		result.Skipped = true
		result.Reason = replicationKeyPrefixExcludedReason
		return result, kind, nil, false
	}

	route, ok := replicator.routeForKey(key)
	if !ok {
		result.Skipped = true
		result.Reason = "topology cannot route key"
		return result, kind, nil, false
	}
	if replicator.self != "" && route.Leader.Leader != "" && route.Leader.Leader != replicator.self {
		result.Skipped = true
		result.Reason = "local node is not elected leader"
		return result, kind, nil, false
	}

	targets := replicator.replicationTargets(route)
	if len(targets) == 0 {
		result.Skipped = true
		result.Reason = "no remote replication targets"
		return result, kind, nil, false
	}
	return result, kind, targets, true
}

func (replicator *HTTPReplicator) planLiveReplicationTargets(ctx context.Context, request CacheCommandRequest, response CacheCommandResponse) (ReplicationResult, replicationPayloadKind, liveReplicationTargetSelection, bool) {
	ctx = replicationContext(ctx)
	command := normalizedCommand(request.Command)
	key := strings.TrimSpace(request.Key)
	result := ReplicationResult{Command: command, Key: key}
	if replicator == nil {
		result.Skipped = true
		result.Reason = "replication is not configured"
		return result, replicationPayloadNone, liveReplicationTargetSelection{}, false
	}
	if err := ctx.Err(); err != nil {
		result.Skipped = true
		result.Reason = err.Error()
		return result, replicationPayloadNone, liveReplicationTargetSelection{}, false
	}
	kind := replicationPayloadKindFor(request, response)
	if kind == replicationPayloadNone {
		result.Skipped = true
		result.Reason = "command is not replicated"
		return result, kind, liveReplicationTargetSelection{}, false
	}
	if !replicator.replicationKeyAllowed(key) {
		result.Skipped = true
		result.Reason = replicationKeyPrefixExcludedReason
		return result, kind, liveReplicationTargetSelection{}, false
	}

	leader, targets, routed := replicator.liveReplicationTargetsForKey(key)
	if !routed {
		result.Skipped = true
		result.Reason = "topology cannot route key"
		return result, kind, liveReplicationTargetSelection{}, false
	}
	if replicator.self != "" && leader != "" && leader != replicator.self {
		result.Skipped = true
		result.Reason = "local node is not elected leader"
		return result, kind, liveReplicationTargetSelection{}, false
	}
	if targets.single.ID == "" {
		result.Skipped = true
		result.Reason = "no remote replication targets"
		return result, kind, liveReplicationTargetSelection{}, false
	}
	return result, kind, targets, true
}

func (replicator *HTTPReplicator) tasksForReplicationPayload(result ReplicationResult, targets []TopologyNode, payload CacheCommandRequest) (ReplicationResult, []replicationTask) {
	tasks := make([]replicationTask, 0, len(targets))
	return result, replicator.appendReplicationTasksForTargets(tasks, targets, payload)
}

func (replicator *HTTPReplicator) appendReplicationTasksForTargets(tasks []replicationTask, targets []TopologyNode, payload CacheCommandRequest) []replicationTask {
	fingerprint := ""
	if replicator.topology != nil {
		fingerprint = replicator.topology.Fingerprint()
	}
	return replicator.appendReplicationTasksForTargetsWithFingerprint(tasks, targets, payload, fingerprint)
}

func (replicator *HTTPReplicator) currentReplicationFencingToken() uint64 {
	if replicator == nil || replicator.topology == nil {
		return 0
	}
	return replicator.topology.FencingToken()
}

func (replicator *HTTPReplicator) appendReplicationTasksForTargetsWithFingerprint(tasks []replicationTask, targets []TopologyNode, payload CacheCommandRequest, fingerprint string) []replicationTask {
	payload = replicator.annotateReplicationPayloadWithFingerprint(payload, fingerprint)
	payloadBytes := 0
	if replicator.batchMaxBytes > 0 {
		payloadBytes = estimatedReplicationRequestBytesWithin(payload, replicationPayloadEstimateThreshold(replicator.batchMaxBytes))
	}
	for _, target := range targets {
		tasks = append(tasks, replicationTask{target: target, payload: payload, payloadBytes: payloadBytes})
	}
	return tasks
}

func (replicator *HTTPReplicator) appendReplicationPayloadToTargetGroups(groups []replicationTaskGroup, indexes map[TopologyNode]int, groupCapacity int, targets []TopologyNode, payload CacheCommandRequest, fingerprint string) []replicationTaskGroup {
	payloadBytes := 0
	if replicator.batchMaxBytes > 0 {
		payloadBytes = estimatedReplicationRequestBytesWithin(payload, replicationPayloadEstimateThreshold(replicator.batchMaxBytes))
	}
	key := strings.TrimSpace(payload.Key)
	for _, target := range targets {
		idx, ok := indexes[target]
		if !ok {
			idx = len(groups)
			indexes[target] = idx
			groups = append(groups, replicationTaskGroup{
				target:               target,
				payloads:             make([]CacheCommandRequest, 0, groupCapacity),
				keys:                 make([]string, 0, groupCapacity),
				payloadBytes:         make([]int, 0, groupCapacity),
				deferredMetadata:     true,
				metadataSource:       replicator.self,
				metadataTopology:     fingerprint,
				metadataFencingToken: replicator.currentReplicationFencingToken(),
			})
		}
		groups[idx].payloads = append(groups[idx].payloads, payload)
		groups[idx].keys = append(groups[idx].keys, key)
		groups[idx].payloadBytes = append(groups[idx].payloadBytes, payloadBytes)
	}
	return groups
}

func (replicator *HTTPReplicator) appendReplicationSyncPayloadToTargetGroups(groups []replicationTaskGroup, indexes map[TopologyNode]int, groupCapacity int, targets []TopologyNode, key string, binaryValue []byte, fingerprint string) []replicationTaskGroup {
	payloadBytes := 0
	if replicator.batchMaxBytes > 0 {
		payloadBytes = estimatedReplicationRequestBytesWithin(CacheCommandRequest{Command: replicationSetCompactCommand, Key: key, BinaryValue: binaryValue}, replicationPayloadEstimateThreshold(replicator.batchMaxBytes))
	}
	payload := replicationSyncPayload{
		key:          key,
		binaryValue:  binaryValue,
		payloadBytes: payloadBytes,
	}
	for _, target := range targets {
		idx, ok := indexes[target]
		if !ok {
			idx = len(groups)
			indexes[target] = idx
			groups = append(groups, replicationTaskGroup{
				target:               target,
				syncPayloads:         make([]replicationSyncPayload, 0, groupCapacity),
				deferredMetadata:     true,
				metadataSource:       replicator.self,
				metadataTopology:     fingerprint,
				metadataFencingToken: replicator.currentReplicationFencingToken(),
			})
		}
		groups[idx].syncPayloads = append(groups[idx].syncPayloads, payload)
	}
	return groups
}

func (replicator *HTTPReplicator) appendReplicationSyncArenaPayloadToTargetGroups(groups []replicationTaskGroup, indexes map[TopologyNode]int, groupCapacity int, targets []TopologyNode, arena *replicationSyncPayloadArena, key string, binaryValue []byte, fingerprint string) ([]replicationTaskGroup, error) {
	payloadBytes := 0
	if replicator.batchMaxBytes > 0 {
		payloadBytes = estimatedReplicationRequestBytesWithin(CacheCommandRequest{Command: replicationSetCompactCommand, Key: key, BinaryValue: binaryValue}, replicationPayloadEstimateThreshold(replicator.batchMaxBytes))
	}
	recordIndex, err := arena.append(key, binaryValue, payloadBytes)
	if err != nil {
		return groups, err
	}
	return replicator.appendReplicationSyncArenaRecordToTargetGroups(groups, indexes, groupCapacity, targets, arena, recordIndex, fingerprint), nil
}

func (replicator *HTTPReplicator) appendReplicationSyncArenaRecordToTargetGroups(groups []replicationTaskGroup, indexes map[TopologyNode]int, groupCapacity int, targets []TopologyNode, arena *replicationSyncPayloadArena, recordIndex uint32, fingerprint string) []replicationTaskGroup {
	for _, target := range targets {
		idx, ok := indexes[target]
		if !ok {
			idx = len(groups)
			indexes[target] = idx
			groups = append(groups, replicationTaskGroup{
				target:               target,
				syncPayloadArena:     arena,
				syncPayloadIndexes:   make([]uint32, 0, groupCapacity),
				deferredMetadata:     true,
				metadataSource:       replicator.self,
				metadataTopology:     fingerprint,
				metadataFencingToken: replicator.currentReplicationFencingToken(),
			})
		}
		groups[idx].syncPayloadIndexes = append(groups[idx].syncPayloadIndexes, recordIndex)
	}
	return groups
}

func (replicator *HTTPReplicator) executeReplicationTasks(ctx context.Context, result ReplicationResult, tasks []replicationTask) ReplicationResult {
	if len(tasks) == 1 && replicator.transport == ReplicationTransportGRPCStream && replicator.grpcLiveSession != nil {
		if direct, ok := replicator.executeSingleLiveReplicationTask(ctx, result, tasks[0]); ok {
			return direct
		}
	}
	return replicator.executeReplicationTaskGroups(ctx, result, replicator.groupReplicationTasksByTarget(tasks))
}

func (replicator *HTTPReplicator) executeSingleLiveReplicationTask(ctx context.Context, result ReplicationResult, task replicationTask) (ReplicationResult, bool) {
	fingerprint := ""
	if replicator.topology != nil {
		fingerprint = replicator.topology.Fingerprint()
	}
	return replicator.executeSingleLiveReplicationTaskWithFingerprint(ctx, result, task, fingerprint)
}

func (replicator *HTTPReplicator) executeSingleLiveReplicationTaskWithFingerprint(ctx context.Context, result ReplicationResult, task replicationTask, fingerprint string) (ReplicationResult, bool) {
	payload, err := liveReplicationGRPCPayload(task.payload)
	if err != nil {
		if !replicator.disableHTTPFallback {
			return result, false
		}
		result.Queued = false
		result.Targets = []ReplicationTargetResult{{Node: task.target.ID, Address: task.target.GRPCAddress, Error: err.Error()}}
		return result, true
	}
	result.Queued = false
	result.Targets = make([]ReplicationTargetResult, 1)
	result.Targets[0] = replicator.grpcLiveSession.executeReplicationTaskGroup(ctx, replicationTaskGroup{
		target:               task.target,
		syncPayloads:         []replicationSyncPayload{payload},
		deferredMetadata:     true,
		metadataSource:       replicator.self,
		metadataTopology:     fingerprint,
		metadataFencingToken: replicator.currentReplicationFencingToken(),
	})
	return result, true
}

func (replicator *HTTPReplicator) executeReplicationTaskGroups(ctx context.Context, result ReplicationResult, groups []replicationTaskGroup) ReplicationResult {
	result.Queued = false
	result.Targets = make([]ReplicationTargetResult, len(groups))
	maxInFlight := replicator.maxInFlight
	if maxInFlight <= 1 || len(groups) <= 1 {
		for idx, group := range groups {
			result.Targets[idx] = replicator.executeReplicationTaskGroup(ctx, group)
		}
		return result
	}
	if maxInFlight > len(groups) {
		maxInFlight = len(groups)
	}
	jobs := make(chan int)
	var workers sync.WaitGroup
	workers.Add(maxInFlight)
	for worker := 0; worker < maxInFlight; worker++ {
		go func() {
			defer workers.Done()
			for idx := range jobs {
				result.Targets[idx] = replicator.executeReplicationTaskGroup(ctx, groups[idx])
			}
		}()
	}
	for idx := range groups {
		jobs <- idx
	}
	close(jobs)
	workers.Wait()
	return result
}

func (replicator *HTTPReplicator) executeReplicationTaskGroup(ctx context.Context, group replicationTaskGroup) ReplicationTargetResult {
	if replicator.transport == ReplicationTransportGRPCStream && replicator.grpcLiveSession != nil {
		streamGroup, err := replicator.liveReplicationGRPCGroup(group)
		if err == nil {
			return replicator.grpcLiveSession.executeReplicationTaskGroup(ctx, streamGroup)
		}
		if replicator.disableHTTPFallback {
			return ReplicationTargetResult{Node: group.target.ID, Address: group.target.GRPCAddress, Error: err.Error()}
		}
	}
	return replicator.executeReplicationTaskGroupHTTP(ctx, group)
}

func (replicator *HTTPReplicator) executeReplicationTaskGroupHTTP(ctx context.Context, group replicationTaskGroup) ReplicationTargetResult {
	targetResult := replicator.executeReplicationTargetGroup(ctx, group)
	if payloads := group.replicationSyncPayloadBatch(); payloads.len() == 1 {
		targetResult.Key = payloads.payload(0).key
	} else if len(group.keys) == 1 {
		targetResult.Key = group.keys[0]
	}
	return targetResult
}

func (replicator *HTTPReplicator) liveReplicationGRPCGroup(group replicationTaskGroup) (replicationTaskGroup, error) {
	if group.replicationSyncPayloadBatch().len() > 0 {
		return group, nil
	}
	if len(group.payloads) == 0 {
		return replicationTaskGroup{}, errors.New("hatriecache: empty live replication group")
	}
	streamPayloads := make([]replicationSyncPayload, 0, len(group.payloads))
	for _, payload := range group.payloads {
		streamPayload, err := liveReplicationGRPCPayload(payload)
		if err != nil {
			return replicationTaskGroup{}, err
		}
		streamPayloads = append(streamPayloads, streamPayload)
	}
	fingerprint := ""
	if replicator.topology != nil {
		fingerprint = replicator.topology.Fingerprint()
	}
	group.syncPayloads = streamPayloads
	group.payloads = nil
	group.keys = nil
	group.payloadBytes = nil
	group.deferredMetadata = true
	group.metadataSource = replicator.self
	group.metadataTopology = fingerprint
	group.metadataFencingToken = replicator.currentReplicationFencingToken()
	return group, nil
}

func liveReplicationGRPCPayload(payload CacheCommandRequest) (replicationSyncPayload, error) {
	key := strings.TrimSpace(payload.Key)
	switch normalizedCommand(payload.Command) {
	case replicationSetCompactCommand:
		if key == "" || len(payload.BinaryValue) == 0 {
			return replicationSyncPayload{}, errors.New("hatriecache: compact live replication value is empty")
		}
		return replicationSyncPayload{key: key, binaryValue: payload.BinaryValue}, nil
	case "INTERNALDEL":
		if key == "" {
			return replicationSyncPayload{}, errors.New("hatriecache: live replication delete key is empty")
		}
		return replicationSyncPayload{key: key}, nil
	default:
		return replicationSyncPayload{}, fmt.Errorf("hatriecache: command %s is not supported by live gRPC replication", payload.Command)
	}
}

func (replicator *HTTPReplicator) executeReplicationTargetGroup(ctx context.Context, group replicationTaskGroup) ReplicationTargetResult {
	if payloads := group.replicationSyncPayloadBatch(); payloads.len() > 0 {
		return replicator.executeDeferredReplicationSyncTargetBatchSource(ctx, group.target, payloads, group.metadataSource, group.metadataTopology)
	}
	if group.deferredMetadata {
		return replicator.executeDeferredReplicationTargetBatch(ctx, group.target, group.payloads, group.metadataSource, group.metadataTopology)
	}
	return replicator.executeReplicationTargetBatch(ctx, group.target, group.payloads)
}

func groupReplicationTasksByTarget(tasks []replicationTask) []replicationTaskGroup {
	if len(tasks) == 0 {
		return nil
	}
	if len(tasks) == 1 {
		task := tasks[0]
		return []replicationTaskGroup{{
			target:       task.target,
			payloads:     []CacheCommandRequest{task.payload},
			keys:         []string{strings.TrimSpace(task.payload.Key)},
			payloadBytes: []int{task.payloadBytes},
		}}
	}
	if len(tasks) <= replicationLinearGroupTaskLimit {
		if replicationTasksHaveAtMostTargets(tasks, replicationLinearGroupTargetLimit) {
			groups, _ := groupReplicationTasksByTargetLinear(tasks, 0)
			return groups
		}
	}
	return groupReplicationTasksByTargetMap(tasks)
}

func replicationTasksHaveAtMostTargets(tasks []replicationTask, maxTargets int) bool {
	if maxTargets <= 0 {
		return false
	}
	var targets [replicationLinearGroupTargetLimit]TopologyNode
	if maxTargets > len(targets) {
		maxTargets = len(targets)
	}
	count := 0
	for _, task := range tasks {
		found := false
		for idx := 0; idx < count; idx++ {
			if replicationTargetsEqual(targets[idx], task.target) {
				found = true
				break
			}
		}
		if found {
			continue
		}
		if count >= maxTargets {
			return false
		}
		targets[count] = task.target
		count++
	}
	return true
}

func groupReplicationTasksByTargetMap(tasks []replicationTask) []replicationTaskGroup {
	groups := make([]replicationTaskGroup, 0, len(tasks))
	indexes := make(map[string]int, len(tasks))
	for _, task := range tasks {
		key := replicationTaskTargetKey(task.target)
		if idx, ok := indexes[key]; ok {
			groups[idx].payloads = append(groups[idx].payloads, task.payload)
			groups[idx].keys = append(groups[idx].keys, strings.TrimSpace(task.payload.Key))
			groups[idx].payloadBytes = append(groups[idx].payloadBytes, task.payloadBytes)
			continue
		}
		indexes[key] = len(groups)
		groups = append(groups, replicationTaskGroup{
			target:       task.target,
			payloads:     []CacheCommandRequest{task.payload},
			keys:         []string{strings.TrimSpace(task.payload.Key)},
			payloadBytes: []int{task.payloadBytes},
		})
	}
	return groups
}

func groupReplicationTasksByTargetLinear(tasks []replicationTask, maxTargets int) ([]replicationTaskGroup, bool) {
	groups := make([]replicationTaskGroup, 0, len(tasks))
	for _, task := range tasks {
		found := -1
		for idx := range groups {
			if replicationTargetsEqual(groups[idx].target, task.target) {
				found = idx
				break
			}
		}
		if found >= 0 {
			groups[found].payloads = append(groups[found].payloads, task.payload)
			groups[found].keys = append(groups[found].keys, strings.TrimSpace(task.payload.Key))
			groups[found].payloadBytes = append(groups[found].payloadBytes, task.payloadBytes)
			continue
		}
		if maxTargets > 0 && len(groups) >= maxTargets {
			return nil, false
		}
		groups = append(groups, replicationTaskGroup{
			target:       task.target,
			payloads:     []CacheCommandRequest{task.payload},
			keys:         []string{strings.TrimSpace(task.payload.Key)},
			payloadBytes: []int{task.payloadBytes},
		})
	}
	return groups, true
}

func replicationTargetsEqual(left TopologyNode, right TopologyNode) bool {
	if left.ID != "" || right.ID != "" {
		return left.ID == right.ID
	}
	return left.Address == right.Address
}

func (replicator *HTTPReplicator) groupReplicationTasksByTarget(tasks []replicationTask) []replicationTaskGroup {
	groups := groupReplicationTasksByTarget(tasks)
	if replicator == nil || replicator.batchMaxBytes <= 0 {
		return groups
	}
	return splitReplicationTaskGroupsByMaxBytes(groups, replicator.batchMaxBytes)
}

func splitReplicationTaskGroupsByMaxBytes(groups []replicationTaskGroup, maxBytes int) []replicationTaskGroup {
	if maxBytes <= 0 || len(groups) == 0 {
		return groups
	}
	if len(groups) == 1 {
		return splitReplicationTaskGroupByMaxBytes(groups[0], maxBytes)
	}
	out := make([]replicationTaskGroup, 0, len(groups))
	for _, group := range groups {
		out = append(out, splitReplicationTaskGroupByMaxBytes(group, maxBytes)...)
	}
	return out
}

func splitReplicationTaskGroupByMaxBytes(group replicationTaskGroup, maxBytes int) []replicationTaskGroup {
	if group.replicationSyncPayloadBatch().len() > 0 {
		return splitReplicationSyncTaskGroupByMaxBytes(group, maxBytes)
	}
	if maxBytes <= 0 || len(group.payloads) <= 1 {
		return []replicationTaskGroup{group}
	}
	threshold := replicationPayloadEstimateThreshold(maxBytes)
	estimatedBytes := group.payloadBytes
	if len(estimatedBytes) != len(group.payloads) {
		estimatedBytes = make([]int, len(group.payloads))
		copy(estimatedBytes, group.payloadBytes)
	}
	keys := group.keys
	if len(keys) != len(group.payloads) {
		keys = make([]string, len(group.payloads))
		copy(keys, group.keys)
		for idx := len(group.keys); idx < len(group.payloads); idx++ {
			keys[idx] = strings.TrimSpace(group.payloads[idx].Key)
		}
	}
	out := make([]replicationTaskGroup, 0, replicationSplitInitialCapacity(len(group.payloads)))
	start := 0
	currentBytes := estimatedReplicationBatchEnvelopeBytes(threshold)
	for idx, payload := range group.payloads {
		itemBytes := replicationTaskPayloadBytes(group, idx, payload, threshold)
		nextBytes, split := replicationBatchItemSize(currentBytes, itemBytes, maxBytes, threshold, idx > start)
		if split {
			out = append(out, replicationTaskGroupRange(group, keys, estimatedBytes, start, idx))
			start = idx
		}
		estimatedBytes[idx] = itemBytes
		currentBytes = nextBytes
	}
	out = append(out, replicationTaskGroupRange(group, keys, estimatedBytes, start, len(group.payloads)))
	return out
}

// Planning and delivery must split at the same byte boundary, including
// allowing an oversized first request in its own batch.
func replicationBatchItemSize(current, item, limit, threshold int, hasItems bool) (int, bool) {
	split := hasItems && current+item+2 > limit
	if split {
		current = estimatedReplicationBatchEnvelopeBytes(threshold)
	}
	return jsonwire.AddEstimate(current, item+2, threshold), split
}

func replicationTaskGroupRange(group replicationTaskGroup, keys []string, payloadBytes []int, start int, end int) replicationTaskGroup {
	return replicationTaskGroup{
		target:               group.target,
		payloads:             group.payloads[start:end],
		keys:                 keys[start:end],
		payloadBytes:         payloadBytes[start:end],
		deferredMetadata:     group.deferredMetadata,
		metadataSource:       group.metadataSource,
		metadataTopology:     group.metadataTopology,
		metadataFencingToken: group.metadataFencingToken,
	}
}

func replicationSplitInitialCapacity(payloads int) int {
	if payloads > 8 {
		return 8
	}
	return payloads
}

func splitReplicationSyncTaskGroupByMaxBytes(group replicationTaskGroup, maxBytes int) []replicationTaskGroup {
	payloads := group.replicationSyncPayloadBatch()
	if maxBytes <= 0 || payloads.len() <= 1 {
		return []replicationTaskGroup{group}
	}
	threshold := replicationPayloadEstimateThreshold(maxBytes)
	if estimate, ok := packedReplicationSyncBatchEstimateUpperBound(group, threshold); ok && estimate <= maxBytes {
		return []replicationTaskGroup{group}
	}
	newGroup := func(start int, end int) replicationTaskGroup {
		current := replicationTaskGroup{
			target:               group.target,
			deferredMetadata:     group.deferredMetadata,
			metadataSource:       group.metadataSource,
			metadataTopology:     group.metadataTopology,
			metadataFencingToken: group.metadataFencingToken,
		}
		if group.syncPayloadArena != nil {
			current.syncPayloadArena = group.syncPayloadArena
			if group.syncPayloadIndexes != nil {
				current.syncPayloadIndexes = group.syncPayloadIndexes[start:end]
			} else {
				current.syncPayloadRecordStart = group.syncPayloadRecordStart + uint32(start)
				current.syncPayloadRecordCount = uint32(end - start)
			}
		} else {
			current.syncPayloads = group.syncPayloads[start:end]
		}
		return current
	}
	start := 0
	currentBytes := estimatedReplicationBatchEnvelopeBytes(threshold)
	out := make([]replicationTaskGroup, 0, replicationSplitInitialCapacity(payloads.len()))
	for idx := 0; idx < payloads.len(); idx++ {
		payload := payloads.payload(idx)
		payloadBytes := payload.payloadBytes
		if payloadBytes <= 0 {
			payloadBytes = estimatedReplicationRequestBytesWithin(CacheCommandRequest{
				Command: replicationSetCompactCommand, Key: payload.key, BinaryValue: payload.binaryValue,
			}, threshold)
		}
		if idx > start && currentBytes+payloadBytes+2 > maxBytes {
			out = append(out, newGroup(start, idx))
			start = idx
			currentBytes = estimatedReplicationBatchEnvelopeBytes(threshold)
		}
		currentBytes = jsonwire.AddEstimate(currentBytes, payloadBytes+2, threshold)
	}
	out = append(out, newGroup(start, payloads.len()))
	return out
}

func packedReplicationSyncBatchEstimateUpperBound(group replicationTaskGroup, threshold int) (int, bool) {
	arena := group.syncPayloadArena
	if arena == nil || group.syncPayloadIndexes != nil || group.syncPayloadRecordStart != 0 ||
		uint64(group.syncPayloadRecordCount) != uint64(len(arena.records)) ||
		len(arena.keyRecords) != len(arena.records) || len(arena.directRecords) != 0 || arena.hasPayloadBytes {
		return 0, false
	}
	if threshold <= 0 {
		threshold = math.MaxInt
	}
	// A JSON key byte expands by at most six bytes as a control escape. The
	// command, empty value/subkey strings, request estimate, and list separator
	// contribute a fixed cost per payload.
	const maxJSONKeyBytesPerInputByte = 6
	perPayload := 64 +
		jsonwire.EstimateJSONStringBytes(replicationSetCompactCommand) +
		3*jsonwire.EstimateJSONStringBytes("") +
		2
	estimate := estimatedReplicationBatchEnvelopeBytes(threshold)
	estimate = addReplicationEstimateProduct(estimate, len(arena.records), perPayload, threshold)
	estimate = addReplicationEstimateProduct(estimate, len(arena.keys), maxJSONKeyBytesPerInputByte, threshold)
	return jsonwire.AddEstimate(estimate, len(arena.values), threshold), true
}

func addReplicationEstimateProduct(total int, count int, bytesPerItem int, threshold int) int {
	if threshold <= 0 || count <= 0 || bytesPerItem <= 0 {
		return total
	}
	if total >= threshold {
		return threshold
	}
	remaining := threshold - total
	if count > (remaining-1)/bytesPerItem {
		return threshold
	}
	return total + count*bytesPerItem
}

func replicationPayloadEstimateThreshold(maxBytes int) int {
	if maxBytes > 0 {
		if maxBytes == math.MaxInt {
			return math.MaxInt
		}
		return maxBytes + 1
	}
	return minCompressedReplicationRequestBytes
}

func replicationTaskPayloadBytes(group replicationTaskGroup, idx int, payload CacheCommandRequest, threshold int) int {
	if idx < len(group.payloadBytes) && group.payloadBytes[idx] > 0 {
		return group.payloadBytes[idx]
	}
	return estimatedReplicationRequestBytesWithin(payload, threshold)
}

func estimatedReplicationBatchEnvelopeBytes(threshold int) int {
	return 64 + jsonwire.EstimateJSONStringBytes("INTERNALBATCH")
}

func replicationTaskTargetKey(target TopologyNode) string {
	if target.ID != "" {
		return "id:" + target.ID
	}
	return "addr:" + target.Address
}

func (replicator *HTTPReplicator) runAsync(ctx context.Context) {
	defer close(replicator.stopped)
	defer replicator.markAsyncClosed()
	var pending *replicationJob
	for {
		if !replicator.waitForAsyncResume(ctx) {
			return
		}
		if pending != nil {
			job := *pending
			pending = nil
			if replicator.AsyncReplicationPaused() {
				pending = &job
				continue
			}
			dequeuedAt := time.Now()
			replicator.markAsyncDequeued(job)
			if !job.enqueuedAt.IsZero() {
				replicator.recordReplicationQueueWait(dequeuedAt.Sub(job.enqueuedAt))
			}
			replicator.refillAsyncOutbox(false)
			serviceStarted := time.Now()
			replicator.runAsyncJob(ctx, job)
			replicator.recordReplicationQueueService(time.Since(serviceStarted))
			replicator.clearAsyncInFlight(job)
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-replicator.done:
			return
		case job := <-replicator.queue:
			pending = &job
		}
	}
}

func (replicator *HTTPReplicator) runAsyncJob(ctx context.Context, job replicationJob) {
	attempts := replicator.attempts
	if attempts == 0 {
		attempts = 1
	}
	var result ReplicationResult
	for attempt := uint(1); attempt <= attempts; attempt++ {
		if err := ctx.Err(); err != nil {
			result = job.result
			result.Queued = false
			result.Skipped = true
			result.Reason = err.Error()
			result.Targets = nil
			result = replicator.attachReplicationHealth(result)
			replicator.storeLastResult(result)
			return
		}
		startedAt := time.Now().UTC()
		result = finishReplicationResult(replicator.executeReplicationTasks(ctx, job.result, job.tasks), startedAt)
		if err := ctx.Err(); err != nil {
			result = job.result
			result.Queued = false
			result.Skipped = true
			result.Reason = err.Error()
			result.Targets = nil
			result = replicator.attachReplicationHealth(result)
			replicator.storeLastResult(result)
			return
		}
		needsRetry := replicationNeedsRetry(result)
		willRetry := needsRetry && attempt < attempts
		replicator.recordAsyncAttempt(job, result, willRetry)
		deadSeq := uint64(0)
		var deadLetters []ReplicationDeadLetter
		deadLettersUpdated := false
		if needsRetry && attempt == attempts {
			deadSeq, deadLetters, deadLettersUpdated = replicator.recordDeadLetter(result, attempt)
		}
		result = replicator.attachReplicationHealth(result)
		replicator.storeLastResult(result)
		if !needsRetry || attempt == attempts {
			replicator.completeAsyncJob(job.id, job.journalSeq, deadSeq, deadLetters, deadLettersUpdated)
			return
		}
		if !replicator.waitForRetry(ctx) {
			return
		}
	}
}

func (replicator *HTTPReplicator) waitForRetry(ctx context.Context) bool {
	retry := replicator.retry
	if retry <= 0 {
		return true
	}
	startedAt := time.Now()
	timer := time.NewTimer(retry)
	defer stopReplicationRetryTimer(timer)
	select {
	case <-ctx.Done():
		return false
	case <-replicator.done:
		return false
	case <-timer.C:
		replicator.recordReplicationRetryDelay(time.Since(startedAt))
		return true
	}
}

func stopReplicationRetryTimer(timer *time.Timer) {
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
}

func replicationNeedsRetry(result ReplicationResult) bool {
	if result.Skipped {
		return false
	}
	for _, target := range result.Targets {
		if !target.OK {
			return true
		}
	}
	return false
}

func (replicator *HTTPReplicator) plannedReplicationTargets(tasks []replicationTask) []ReplicationTargetResult {
	// Link task indices in first-seen target order without copying payloads.
	// Links always point forward, so zero marks the end of a chain.
	type link struct {
		next, tail  int
		head, split bool
	}
	var small [replicationLinearGroupTaskLimit]link
	links := small[:]
	var heads map[replicationGRPCStreamTargetKey]int
	if len(tasks) > len(small) {
		links = make([]link, len(tasks))
		heads = make(map[replicationGRPCStreamTargetKey]int, len(tasks))
	}
	count := 0
	for i := range tasks {
		first := i
		if heads != nil {
			key := grpcStreamTargetKey(tasks[i].target)
			if idx, ok := heads[key]; ok {
				first = idx
			} else {
				heads[key] = i
			}
		} else {
			for j := 0; j < i; j++ {
				if links[j].head && replicationTargetsEqual(tasks[j].target, tasks[i].target) {
					first = j
					break
				}
			}
		}
		if first == i {
			links[i].head = true
			count++
		} else {
			links[links[first].tail].next = i
		}
		links[first].tail = i
	}
	if replicator != nil && replicator.batchMaxBytes > 0 {
		limit := replicator.batchMaxBytes
		threshold := replicationPayloadEstimateThreshold(limit)
		for i := range tasks {
			if !links[i].head || links[i].next == 0 {
				continue
			}
			current := estimatedReplicationBatchEnvelopeBytes(threshold)
			for j := i; ; j = links[j].next {
				size := tasks[j].payloadBytes
				if size <= 0 {
					size = estimatedReplicationRequestBytesWithin(tasks[j].payload, threshold)
				}
				current, links[j].split = replicationBatchItemSize(current, size, limit, threshold, j != i)
				if links[j].split {
					count++
				}
				if links[j].next == 0 {
					break
				}
			}
		}
	}
	out := make([]ReplicationTargetResult, 0, count)
	for i := range tasks {
		if !links[i].head {
			continue
		}
		target := tasks[i].target
		for j := i; ; j = links[j].next {
			if j == i || links[j].split {
				result := ReplicationTargetResult{Node: target.ID, Address: target.Address}
				if next := links[j].next; next == 0 || links[next].split {
					result.Key = strings.TrimSpace(tasks[j].payload.Key)
				}
				out = append(out, result)
			}
			if links[j].next == 0 {
				break
			}
		}
	}
	return out
}

func (replicator *HTTPReplicator) syncAll(ctx context.Context, trie *HatTrie, prefix string) ReplicationResult {
	return replicator.syncAllPaged(ctx, trie, prefix, defaultReplicationSyncKeyPageSize)
}

func (replicator *HTTPReplicator) annotateReplicationPayload(payload CacheCommandRequest) CacheCommandRequest {
	fingerprint := ""
	if replicator != nil && replicator.topology != nil {
		fingerprint = replicator.topology.Fingerprint()
	}
	return replicator.annotateReplicationPayloadWithFingerprint(payload, fingerprint)
}

func (replicator *HTTPReplicator) annotateReplicationPayloadWithFingerprint(payload CacheCommandRequest, fingerprint string) CacheCommandRequest {
	if replicator == nil {
		return payload
	}
	return replicator.annotateReplicationPayloadWithMetadata(payload, replicator.self, fingerprint)
}

func (replicator *HTTPReplicator) annotateReplicationPayloadWithMetadata(payload CacheCommandRequest, source string, fingerprint string) CacheCommandRequest {
	if replicator == nil {
		return payload
	}
	if payload.Pairs == nil {
		payload.Pairs = Map{}
	}
	if source != "" {
		payload.Pairs[replicationMetaSourceNode] = source
	}
	payload.Pairs[replicationMetaSequence] = strconv.FormatUint(replicator.nextReplicationSequence(), 10)
	if fingerprint != "" {
		payload.Pairs[replicationMetaTopologyFingerprint] = fingerprint
	}
	if replicator.topology != nil {
		if fencingToken := replicator.topology.FencingToken(); fencingToken > 0 {
			payload.Pairs[replicationMetaFencingToken] = strconv.FormatUint(fencingToken, 10)
		}
	}
	for key, value := range replicationSchemaMetadataPairs(replicator.currentReplicationSchema()) {
		payload.Pairs[key] = value
	}
	return payload
}

func (replicator *HTTPReplicator) nextReplicationSequence() uint64 {
	replicator.mu.Lock()
	defer replicator.mu.Unlock()
	replicator.sequence++
	if replicator.queue != nil && replicator.sequence > replicator.queueStats.SourceSequence {
		replicator.queueStats.SourceSequence = replicator.sequence
		replicator.refreshReplicationLagLocked()
	}
	return replicator.sequence
}

type replicationSyncPage struct {
	scanned      int
	nextAfterKey string
	hasMore      bool
}

type replicationSyncCursor struct {
	scan       *hatTrieScanCursor
	partitions *replicationPartitionSyncCursor
	packedKeys bool
	// sharedReadOnly requires a callback that does not read or mutate trie-owned
	// value storage. The fallback key collector is the only production caller.
	sharedReadOnly    bool
	carryValues       bool
	disableValueCarry bool
	prefix            string
	visited           int
	restarts          int
}

type replicationPartitionSyncCursor struct {
	set         *localPartitionSet
	scans       []*hatTrieScanCursor
	accounted   []int
	generations []uint64
	heads       replicationPartitionSyncHeap
}

type replicationPartitionSyncItem struct {
	partition int
	entry     Entry
}

type replicationPartitionSyncHeap []replicationPartitionSyncItem

func (items replicationPartitionSyncHeap) Len() int { return len(items) }
func (items replicationPartitionSyncHeap) Less(left int, right int) bool {
	return items[left].entry.Key < items[right].entry.Key
}
func (items replicationPartitionSyncHeap) Swap(left int, right int) {
	items[left], items[right] = items[right], items[left]
}
func (items *replicationPartitionSyncHeap) push(item replicationPartitionSyncItem) {
	*items = append(*items, item)
	index := len(*items) - 1
	for index > 0 {
		parent := (index - 1) / 2
		if !items.Less(index, parent) {
			return
		}
		items.Swap(index, parent)
		index = parent
	}
}

func (items *replicationPartitionSyncHeap) down(index int) {
	for {
		left := index*2 + 1
		if left >= len(*items) {
			return
		}
		smallest := left
		right := left + 1
		if right < len(*items) && items.Less(right, left) {
			smallest = right
		}
		if !items.Less(smallest, index) {
			return
		}
		items.Swap(index, smallest)
		index = smallest
	}
}

func (cursor *replicationSyncCursor) close(trie *HatTrie) {
	if cursor == nil || trie == nil {
		return
	}
	if partitions := trie.localPartitionSet(); partitions != nil {
		lockLocalPartitionSet(partitions)
		defer unlockLocalPartitionSet(partitions)
		cursor.closePartitionsLocked(partitions)
		return
	}
	trie.mu.Lock()
	defer trie.mu.Unlock()
	cursor.closeLocked(trie)
}

func lockLocalPartitionSet(set *localPartitionSet) {
	for _, child := range set.tries {
		child.mu.Lock()
	}
}

func unlockLocalPartitionSet(set *localPartitionSet) {
	for index := len(set.tries) - 1; index >= 0; index-- {
		set.tries[index].mu.Unlock()
	}
}

func (cursor *replicationSyncCursor) accountPartitionVisits() {
	if cursor == nil || cursor.partitions == nil {
		return
	}
	for index, scan := range cursor.partitions.scans {
		if scan == nil {
			continue
		}
		cursor.visited += scan.visited - cursor.partitions.accounted[index]
		cursor.partitions.accounted[index] = scan.visited
	}
}

func (cursor *replicationSyncCursor) closePartitionsLocked(set *localPartitionSet) {
	if cursor == nil || cursor.partitions == nil {
		return
	}
	cursor.accountPartitionVisits()
	for index, scan := range cursor.partitions.scans {
		if scan != nil {
			scan.closeLocked(set.tries[index])
		}
	}
	cursor.partitions = nil
}

func (cursor *replicationSyncCursor) closeLocked(trie *HatTrie) {
	if cursor == nil || cursor.scan == nil {
		return
	}
	cursor.scan.closeLocked(trie)
	cursor.scan = nil
}

func replicationSyncEntriesPage(trie *HatTrie, prefix string, afterKey string, hasAfterKey bool, limit int, visit func(Entry) error) (replicationSyncPage, error) {
	cursor := &replicationSyncCursor{}
	defer cursor.close(trie)
	return replicationSyncEntriesPageWithCursor(trie, prefix, afterKey, hasAfterKey, limit, cursor, visit)
}

func replicationSyncEntriesPageWithCursor(trie *HatTrie, prefix string, afterKey string, hasAfterKey bool, limit int, cursor *replicationSyncCursor, visit func(Entry) error) (replicationSyncPage, error) {
	if limit <= 0 {
		limit = 1
	}
	if cursor == nil {
		return replicationSyncPage{}, errors.New("hatriecache: replication sync cursor is nil")
	}
	cursor.carryValues = false
	if partitions := trie.localPartitionSet(); partitions != nil {
		return replicationSyncPartitionEntriesPageWithCursor(trie, partitions, prefix, afterKey, hasAfterKey, limit, cursor, visit)
	}
	if cursor.sharedReadOnly {
		trie.replicationReadOnlyScanMu.Lock()
		defer trie.replicationReadOnlyScanMu.Unlock()

		trie.mu.RLock()
		canUseSharedLock := len(trie.expires) == 0 && (cursor.scan == nil || len(cursor.scan.expired) == 0)
		if canUseSharedLock {
			defer trie.mu.RUnlock()
			keysOnly := cursor.packedKeys && len(trie.counterWriteStripes) > 0
			cursor.carryValues = cursor.packedKeys && !keysOnly && !cursor.disableValueCarry
			return replicationSyncEntriesPageLocked(trie, prefix, afterKey, hasAfterKey, limit, cursor, visit, time.Time{}, keysOnly)
		}
		trie.mu.RUnlock()
	}

	trie.mu.Lock()
	defer trie.mu.Unlock()
	now := time.Time{}
	if len(trie.expires) > 0 {
		now = trie.currentTime()
	}
	return replicationSyncEntriesPageLocked(trie, prefix, afterKey, hasAfterKey, limit, cursor, visit, now, false)
}

func replicationSyncEntriesPageLocked(trie *HatTrie, prefix string, afterKey string, hasAfterKey bool, limit int, cursor *replicationSyncCursor, visit func(Entry) error, now time.Time, keysOnly bool) (replicationSyncPage, error) {
	generation := atomic.LoadUint64(&trie.mutationEpoch)
	if cursor.scan == nil || cursor.prefix != prefix || cursor.scan.generation != generation || cursor.scan.keysOnly != keysOnly {
		restarting := cursor.scan != nil
		cursor.closeLocked(trie)
		var scan *hatTrieScanCursor
		var err error
		if keysOnly {
			scan, err = trie.newPackedKeyOnlyScanCursorLocked(prefix, true)
		} else if cursor.packedKeys {
			scan, err = trie.newPackedScanCursorLocked(prefix, true)
		} else {
			scan, err = trie.newScanCursorLocked(prefix, true)
		}
		if err != nil {
			return replicationSyncPage{}, err
		}
		cursor.scan = scan
		cursor.prefix = prefix
		if restarting {
			cursor.restarts++
		}
	}

	page := replicationSyncPage{}
	visitedBefore := cursor.scan.visited
	defer func() {
		if cursor.scan != nil {
			cursor.visited += cursor.scan.visited - visitedBefore
		}
	}()
	for {
		entry, ok := cursor.scan.currentLiveEntryLocked(trie, now)
		if !ok {
			cursor.visited += cursor.scan.visited - visitedBefore
			visitedBefore = cursor.scan.visited
			cursor.closeLocked(trie)
			return page, nil
		}
		if hasAfterKey && entry.Key <= afterKey {
			cursor.scan.consume()
			continue
		}
		if page.scanned >= limit {
			page.hasMore = true
			return page, nil
		}
		page.scanned++
		page.nextAfterKey = entry.Key
		if cursor.packedKeys && (page.scanned == limit || cursor.scan.currentEntryEndsScan()) {
			page.nextAfterKey = strings.Clone(entry.Key)
		}
		if visit != nil {
			if err := visit(entry); err != nil {
				cursor.visited += cursor.scan.visited - visitedBefore
				visitedBefore = cursor.scan.visited
				cursor.closeLocked(trie)
				return replicationSyncPage{}, err
			}
		}
		cursor.scan.consume()
	}
}

func replicationSyncPartitionEntriesPageWithCursor(trie *HatTrie, set *localPartitionSet, prefix string, afterKey string, hasAfterKey bool, limit int, cursor *replicationSyncCursor, visit func(Entry) error) (replicationSyncPage, error) {
	lockLocalPartitionSet(set)
	defer unlockLocalPartitionSet(set)

	valid := cursor.partitions != nil && cursor.partitions.set == set && cursor.prefix == prefix
	if valid {
		for index, child := range set.tries {
			if cursor.partitions.generations[index] != child.mutationEpoch {
				valid = false
				break
			}
		}
	}
	if !valid {
		restarting := cursor.partitions != nil
		cursor.closePartitionsLocked(set)
		partitionCursor, err := newReplicationPartitionSyncCursorLocked(trie, set, prefix, cursor.packedKeys)
		if err != nil {
			return replicationSyncPage{}, err
		}
		cursor.partitions = partitionCursor
		cursor.prefix = prefix
		if restarting {
			cursor.restarts++
		}
	}
	defer cursor.accountPartitionVisits()

	page := replicationSyncPage{}
	for cursor.partitions != nil && len(cursor.partitions.heads) != 0 {
		item := cursor.partitions.heads[0]
		if hasAfterKey && item.entry.Key <= afterKey {
			if err := cursor.advancePartitionHeadLocked(trie, set); err != nil {
				cursor.closePartitionsLocked(set)
				return replicationSyncPage{}, err
			}
			continue
		}
		if page.scanned >= limit {
			page.hasMore = true
			return page, nil
		}
		page.scanned++
		page.nextAfterKey = item.entry.Key
		scan := cursor.partitions.scans[item.partition]
		if cursor.packedKeys && (page.scanned == limit || scan.currentEntryEndsScan()) {
			page.nextAfterKey = strings.Clone(item.entry.Key)
		}
		if visit != nil {
			if err := visit(item.entry); err != nil {
				cursor.closePartitionsLocked(set)
				return replicationSyncPage{}, err
			}
		}
		if err := cursor.advancePartitionHeadLocked(trie, set); err != nil {
			cursor.closePartitionsLocked(set)
			return replicationSyncPage{}, err
		}
	}
	cursor.closePartitionsLocked(set)
	return page, nil
}

func newReplicationPartitionSyncCursorLocked(trie *HatTrie, set *localPartitionSet, prefix string, packedKeys bool) (*replicationPartitionSyncCursor, error) {
	cursor := &replicationPartitionSyncCursor{
		set:         set,
		scans:       make([]*hatTrieScanCursor, len(set.tries)),
		accounted:   make([]int, len(set.tries)),
		generations: make([]uint64, len(set.tries)),
		heads:       make(replicationPartitionSyncHeap, 0, len(set.tries)),
	}
	now := trie.currentTime()
	for index, child := range set.tries {
		child.ensureOpen()
		var scan *hatTrieScanCursor
		var err error
		if packedKeys {
			scan, err = child.newPackedScanCursorLocked(prefix, true)
		} else {
			scan, err = child.newScanCursorLocked(prefix, true)
		}
		if err != nil {
			for closeIndex, opened := range cursor.scans {
				if opened != nil {
					opened.closeLocked(set.tries[closeIndex])
				}
			}
			return nil, err
		}
		cursor.scans[index] = scan
		if entry, ok := scan.currentLiveEntryLocked(child, now); ok {
			cursor.heads.push(replicationPartitionSyncItem{partition: index, entry: entry})
		}
		cursor.generations[index] = child.mutationEpoch
	}
	return cursor, nil
}

func (cursor *replicationSyncCursor) advancePartitionHeadLocked(trie *HatTrie, set *localPartitionSet) error {
	item := cursor.partitions.heads[0]
	scan := cursor.partitions.scans[item.partition]
	child := set.tries[item.partition]
	scan.consume()
	entry, ok := scan.currentLiveEntryLocked(child, trie.currentTime())
	cursor.partitions.generations[item.partition] = child.mutationEpoch
	if ok {
		cursor.partitions.heads[0] = replicationPartitionSyncItem{partition: item.partition, entry: entry}
		cursor.partitions.heads.down(0)
		return nil
	}
	last := len(cursor.partitions.heads) - 1
	cursor.partitions.heads[0] = cursor.partitions.heads[last]
	cursor.partitions.heads = cursor.partitions.heads[:last]
	if len(cursor.partitions.heads) != 0 {
		cursor.partitions.heads.down(0)
	}
	scan.closeLocked(child)
	cursor.visited += scan.visited - cursor.partitions.accounted[item.partition]
	cursor.partitions.accounted[item.partition] = scan.visited
	cursor.partitions.scans[item.partition] = nil
	return nil
}

func (replicator *HTTPReplicator) storeLastResult(result ReplicationResult) {
	if replicator == nil {
		return
	}
	replicator.mu.Lock()
	defer replicator.mu.Unlock()
	hasStarted := result.StartedAt != nil
	hasFinished := result.FinishedAt != nil
	targets := result.Targets
	lastTargets := replicator.last.Targets
	startedAt := replicator.last.StartedAt
	if hasStarted {
		if startedAt == nil {
			startedAt = new(time.Time)
		}
		*startedAt = *result.StartedAt
	}
	finishedAt := replicator.last.FinishedAt
	if hasFinished {
		if finishedAt == nil {
			finishedAt = new(time.Time)
		}
		*finishedAt = *result.FinishedAt
	}
	result.StartedAt = nil
	result.FinishedAt = nil
	result.Targets = nil
	// LastResult reads these from live state. Only synchronous callers
	// can observe a queue supplied with the stored result.
	if replicator.queue != nil {
		result.Queue = nil
	}
	result.DeadLetters = nil
	result.CircuitBreakers = nil
	replicator.last = cloneReplicationResult(result)
	if hasStarted {
		replicator.last.StartedAt = startedAt
	}
	if hasFinished {
		replicator.last.FinishedAt = finishedAt
	}
	if targets != nil {
		replicator.last.Targets = cloneReplicationTargetsInto(lastTargets, targets)
	}
}

func finishReplicationResult(result ReplicationResult, startedAt time.Time) ReplicationResult {
	if startedAt.IsZero() {
		startedAt = time.Now().UTC()
	}
	finishedAt := time.Now().UTC()
	timestamps := &[2]time.Time{startedAt, finishedAt}
	result.StartedAt = &timestamps[0]
	result.FinishedAt = &timestamps[1]
	result.DurationMillis = finishedAt.Sub(startedAt).Milliseconds()
	if result.DurationMillis < 0 {
		result.DurationMillis = 0
	}
	return result
}

func (replicator *HTTPReplicator) attachReplicationHealth(result ReplicationResult) ReplicationResult {
	if replicator != nil && replicator.queue != nil && result.Queue == nil {
		replicator.mu.RLock()
		stats := replicator.queueStatsLocked()
		replicator.mu.RUnlock()
		result.Queue = &stats
	}
	if replicator != nil && result.CircuitBreakers == nil {
		result.CircuitBreakers = replicator.replicationCircuitBreakers()
	}
	return withReplicationHealth(result)
}

func withReplicationHealth(result ReplicationResult) ReplicationResult {
	result.Health, result.HealthScore, result.HealthReason = replicationHealth(result)
	return result
}

func replicationHealth(result ReplicationResult) (string, int, string) {
	if result.Skipped && result.Reason == "replication is not configured" {
		return "disabled", 0, "replication is not configured"
	}

	score := 100
	reason := "healthy"
	if result.Queue != nil {
		queue := result.Queue
		if queue.Closed {
			return "unhealthy", 0, "replication queue is closed"
		}
		if queue.Capacity > 0 && queue.Depth > 0 {
			fillPercent := (queue.Depth * 100) / queue.Capacity
			switch {
			case fillPercent >= 100:
				score -= 45
				reason = "replication queue is full"
			case fillPercent >= 75:
				score -= 25
				if reason == "healthy" {
					reason = "replication queue is above 75%"
				}
			case fillPercent >= 50:
				score -= 10
				if reason == "healthy" {
					reason = "replication queue is above 50%"
				}
			}
		}
		if queue.Dropped > 0 {
			score -= 30
			reason = "async replication drops recorded"
		}
		if queue.Failures > 0 {
			penalty := 20
			if queue.Attempts > 0 {
				penalty = int(math.Ceil((float64(queue.Failures) / float64(queue.Attempts)) * 40))
				if penalty < 10 {
					penalty = 10
				}
				if penalty > 40 {
					penalty = 40
				}
			}
			score -= penalty
			if reason == "healthy" {
				reason = "target failures recorded"
			}
		}
		switch {
		case queue.OldestQueuedAgeMillis >= int64((5 * time.Minute).Milliseconds()):
			score -= 30
			reason = "old queued replication work"
		case queue.OldestQueuedAgeMillis >= int64((30 * time.Second).Milliseconds()):
			score -= 10
			if reason == "healthy" {
				reason = "queued replication work is aging"
			}
		}
		switch {
		case queue.InFlightAgeMillis >= int64((5 * time.Minute).Milliseconds()):
			score -= 30
			reason = "replication delivery is stuck"
		case queue.InFlightAgeMillis >= int64((30 * time.Second).Milliseconds()):
			score -= 10
			if reason == "healthy" {
				reason = "replication delivery is slow"
			}
		}
	}
	if result.DeadLetterCount > 0 {
		score -= 25
		if reason == "healthy" {
			reason = "replication dead letters retained"
		}
	}
	openBreakers := 0
	halfOpenBreakers := 0
	for _, breaker := range result.CircuitBreakers {
		switch breaker.State {
		case replicationCircuitOpen:
			openBreakers++
		case replicationCircuitHalfOpen:
			halfOpenBreakers++
		}
	}
	if openBreakers > 0 {
		score -= 30
		reason = "replication circuit breaker open"
	} else if halfOpenBreakers > 0 {
		score -= 10
		if reason == "healthy" {
			reason = "replication circuit breaker probing"
		}
	}

	failedTargets := 0
	for _, target := range result.Targets {
		if !target.OK {
			failedTargets++
		}
	}
	if failedTargets > 0 {
		if failedTargets == len(result.Targets) {
			score -= 40
			reason = "all replication targets failed"
		} else {
			score -= 20
			if reason == "healthy" {
				reason = "some replication targets failed"
			}
		}
	}

	score = clampReplicationHealthScore(score)
	status := "unhealthy"
	if score >= 90 {
		status = "ok"
	} else if score >= 60 {
		status = "degraded"
	}
	return status, score, reason
}

func clampReplicationHealthScore(score int) int {
	if score < 0 {
		return 0
	}
	if score > 100 {
		return 100
	}
	return score
}

func (replicator *HTTPReplicator) routeForKey(key string) (ElectionKeyRoute, bool) {
	if replicator.election != nil {
		return replicator.election.LeaderForKey(key)
	}
	if replicator.topology == nil {
		return ElectionKeyRoute{}, false
	}
	route, ok := replicator.topology.Route(key)
	if !ok {
		return ElectionKeyRoute{}, false
	}
	return ElectionKeyRoute{
		Key:   key,
		Route: route,
		Leader: ElectionLeader{
			Shard:     route.Shard.ID,
			Leader:    route.Shard.Primary,
			Available: true,
			Primary:   route.Shard.Primary,
			// The planner reads both lists without mutation. Route already
			// built a private primary-first list for this key.
			Candidates: route.Owners,
		},
	}, true
}

func (replicator *HTTPReplicator) snapshotReplicationRouting() (replicationRoutingSnapshot, bool) {
	if replicator == nil || replicator.topology == nil {
		return replicationRoutingSnapshot{}, false
	}
	return newReplicationRoutingSnapshot(replicator.self, replicator.topology, replicator.election)
}

func newReplicationRoutingSnapshot(self string, topologyStore *TopologyStore, election *ElectionStore) (replicationRoutingSnapshot, bool) {
	if topologyStore == nil {
		return replicationRoutingSnapshot{}, false
	}
	topology, fingerprint := topologyStore.replicationRoutingGeneration()
	snapshot := replicationRoutingSnapshot{
		topology:    topology,
		self:        self,
		fingerprint: fingerprint,
	}
	if election != nil {
		snapshot.inactive = election.inactiveNodesSnapshot(topology)
	}
	if topologyMode(topology.Mode) == TopologyModeFullReplica {
		shard, ok := fullReplicaShard(topology)
		if !ok {
			return replicationRoutingSnapshot{}, false
		}
		snapshot.shards = []TopologyShard{shard}
	} else {
		snapshot.shards = topology.Shards
	}
	if len(snapshot.shards) == 0 {
		return replicationRoutingSnapshot{}, false
	}
	snapshot.leaders = make([]ElectionLeader, len(snapshot.shards))
	snapshot.targets = make([][]TopologyNode, len(snapshot.shards))
	if len(snapshot.shards) == 1 {
		shard := snapshot.shards[0]
		candidates := routeOwners(shard)
		snapshot.targets[0] = precomputedNormalizedReplicationTargets(candidates, topology.Nodes, snapshot.inactive, snapshot.self)
		leader := ElectionLeader{
			Shard:      shard.ID,
			Primary:    shard.Primary,
			Candidates: candidates,
		}
		if election == nil {
			leader.Leader = shard.Primary
			leader.Available = true
		} else {
			for _, nodeID := range candidates {
				if !snapshot.inactive[nodeID] {
					leader.Leader = nodeID
					leader.Available = true
					break
				}
			}
		}
		snapshot.leaders[0] = leader
		return snapshot, true
	}
	for groupStart := 0; groupStart < len(snapshot.shards); groupStart += replicationOwnerBackingGroupSize {
		groupEnd := min(groupStart+replicationOwnerBackingGroupSize, len(snapshot.shards))
		ownerCount := 0
		for _, shard := range snapshot.shards[groupStart:groupEnd] {
			if shard.Primary != "" {
				ownerCount++
			}
			ownerCount += len(shard.Replicas)
		}
		ownerBacking := make([]string, 0, ownerCount)
		targetBacking := make([]TopologyNode, 0, ownerCount)
		for index := groupStart; index < groupEnd; index++ {
			shard := snapshot.shards[index]
			start := len(ownerBacking)
			if shard.Primary != "" {
				ownerBacking = append(ownerBacking, shard.Primary)
			}
			ownerBacking = append(ownerBacking, shard.Replicas...)
			candidates := ownerBacking[start:len(ownerBacking):len(ownerBacking)]
			targetStart := len(targetBacking)
			targetBacking = appendPrecomputedNormalizedReplicationTargets(targetBacking, candidates, topology.Nodes, snapshot.inactive, snapshot.self)
			snapshot.targets[index] = targetBacking[targetStart:len(targetBacking):len(targetBacking)]
			leader := ElectionLeader{
				Shard:      shard.ID,
				Primary:    shard.Primary,
				Candidates: candidates,
			}
			if election == nil {
				leader.Leader = shard.Primary
				leader.Available = true
			} else {
				for _, nodeID := range candidates {
					if !snapshot.inactive[nodeID] {
						leader.Leader = nodeID
						leader.Available = true
						break
					}
				}
			}
			snapshot.leaders[index] = leader
		}
	}
	return snapshot, true
}

func (snapshot replicationRoutingSnapshot) routeForKey(key string) (ElectionKeyRoute, bool) {
	if len(snapshot.shards) == 0 {
		return ElectionKeyRoute{}, false
	}
	mode := topologyMode(snapshot.topology.Mode)
	shardIndex := 0
	var bucket *uint32
	if mode != TopologyModeFullReplica {
		if snapshot.topology.BucketCount > 0 {
			value := hashKeyToBucket(key, snapshot.topology.BucketCount)
			selected, ok := replicationRoutingShardIndexForBucket(snapshot.topology, value, snapshot.shards)
			if !ok {
				return ElectionKeyRoute{}, false
			}
			shardIndex = selected
			bucket = &value
		} else {
			shardIndex = hashKeyToShardIndex(key, len(snapshot.shards))
		}
	}
	shard := snapshot.shards[shardIndex]
	owners := snapshot.leaders[shardIndex].Candidates
	route := TopologyRoute{Key: key, Mode: mode, Bucket: bucket, Shard: shard, Owners: owners}
	return ElectionKeyRoute{Key: key, Route: route, Leader: snapshot.leaders[shardIndex]}, true
}

func (snapshot replicationRoutingSnapshot) routeForKeyAndTargets(key string) (ElectionKeyRoute, []TopologyNode, bool) {
	if len(snapshot.shards) == 0 {
		return ElectionKeyRoute{}, nil, false
	}
	mode := topologyMode(snapshot.topology.Mode)
	shardIndex := 0
	var bucket *uint32
	if mode != TopologyModeFullReplica {
		if snapshot.topology.BucketCount > 0 {
			value := hashKeyToBucket(key, snapshot.topology.BucketCount)
			selected, ok := replicationRoutingShardIndexForBucket(snapshot.topology, value, snapshot.shards)
			if !ok {
				return ElectionKeyRoute{}, nil, false
			}
			shardIndex = selected
			bucket = &value
		} else {
			shardIndex = hashKeyToShardIndex(key, len(snapshot.shards))
		}
	}
	shard := snapshot.shards[shardIndex]
	owners := snapshot.leaders[shardIndex].Candidates
	route := ElectionKeyRoute{
		Key: key,
		Route: TopologyRoute{
			Key:    key,
			Mode:   mode,
			Bucket: bucket,
			Shard:  shard,
			Owners: owners,
		},
		Leader: snapshot.leaders[shardIndex],
	}
	return route, snapshot.targets[shardIndex], true
}

func (snapshot replicationRoutingSnapshot) replicationScanRouteForKey(key string) (ElectionKeyRoute, bool) {
	if len(snapshot.shards) != 1 {
		return snapshot.routeForKey(key)
	}
	shard := snapshot.shards[0]
	owners := snapshot.leaders[0].Candidates
	route := TopologyRoute{
		Key:    key,
		Mode:   topologyMode(snapshot.topology.Mode),
		Shard:  shard,
		Owners: owners,
	}
	return ElectionKeyRoute{Key: key, Route: route, Leader: snapshot.leaders[0]}, true
}

func (snapshot replicationRoutingSnapshot) replicationScanRouteForKeyAndTargets(key string) (ElectionKeyRoute, []TopologyNode, bool) {
	if len(snapshot.shards) != 1 {
		return snapshot.routeForKeyAndTargets(key)
	}
	shard := snapshot.shards[0]
	owners := snapshot.leaders[0].Candidates
	route := TopologyRoute{
		Key:    key,
		Mode:   topologyMode(snapshot.topology.Mode),
		Shard:  shard,
		Owners: owners,
	}
	return ElectionKeyRoute{Key: key, Route: route, Leader: snapshot.leaders[0]}, snapshot.targets[0], true
}

func (snapshot replicationRoutingSnapshot) replicationTargets(route ElectionKeyRoute) []TopologyNode {
	index, ok := snapshot.shardIndex(route.Route.Shard.ID)
	if !ok {
		return nil
	}
	return snapshot.targets[index]
}

func (snapshot replicationRoutingSnapshot) replicationOwners(shardID uint32) []string {
	index, ok := snapshot.shardIndex(shardID)
	if !ok {
		return nil
	}
	return snapshot.leaders[index].Candidates
}

func (snapshot replicationRoutingSnapshot) shardIndex(shardID uint32) (int, bool) {
	index := sort.Search(len(snapshot.shards), func(index int) bool {
		return snapshot.shards[index].ID >= shardID
	})
	return index, index < len(snapshot.shards) && snapshot.shards[index].ID == shardID
}

func replicationRoutingShardIndexForBucket(topology ClusterTopology, bucket uint32, shards []TopologyShard) (int, bool) {
	if len(topology.BucketRanges) > 8 {
		rangeIndex := sort.Search(len(topology.BucketRanges), func(index int) bool {
			return topology.BucketRanges[index].End >= bucket
		})
		if rangeIndex < len(topology.BucketRanges) && bucket >= topology.BucketRanges[rangeIndex].Start {
			shardID := topology.BucketRanges[rangeIndex].Shard
			index := sort.Search(len(shards), func(index int) bool {
				return shards[index].ID >= shardID
			})
			return index, index < len(shards) && shards[index].ID == shardID
		}
	} else {
		for _, bucketRange := range topology.BucketRanges {
			if bucket < bucketRange.Start || bucket > bucketRange.End {
				continue
			}
			index := sort.Search(len(shards), func(index int) bool {
				return shards[index].ID >= bucketRange.Shard
			})
			return index, index < len(shards) && shards[index].ID == bucketRange.Shard
		}
	}
	if len(shards) == 0 {
		return 0, false
	}
	return int(bucket % uint32(len(shards))), true
}

func precomputedNormalizedReplicationTargets(owners []string, nodes []TopologyNode, inactive map[string]bool, self string) []TopologyNode {
	targets := make([]TopologyNode, 0, len(owners))
	for _, nodeID := range owners {
		nodeID = strings.TrimSpace(nodeID)
		if nodeID == "" || nodeID == self {
			continue
		}
		if inactive[nodeID] {
			continue
		}
		node, ok := normalizedTopologyNode(nodes, nodeID)
		if !ok {
			continue
		}
		targets = append(targets, node)
	}
	sortReplicationTargets(targets)
	return targets
}

func sortReplicationTargets(targets []TopologyNode) {
	if len(targets) <= replicationGenericTargetSortLimit {
		slices.SortFunc(targets, func(a, b TopologyNode) int {
			return strings.Compare(a.ID, b.ID)
		})
	} else {
		sort.Slice(targets, func(i, j int) bool {
			return targets[i].ID < targets[j].ID
		})
	}
}

func appendPrecomputedNormalizedReplicationTargets(targets []TopologyNode, owners []string, nodes []TopologyNode, inactive map[string]bool, self string) []TopologyNode {
	start := len(targets)
	for _, nodeID := range owners {
		nodeID = strings.TrimSpace(nodeID)
		if nodeID == "" || nodeID == self {
			continue
		}
		if inactive[nodeID] {
			continue
		}
		node, ok := normalizedTopologyNode(nodes, nodeID)
		if !ok {
			continue
		}
		targets = append(targets, node)
	}
	sortReplicationTargets(targets[start:])
	return targets
}

func (replicator *HTTPReplicator) liveReplicationTargetsForKey(key string) (string, liveReplicationTargetSelection, bool) {
	if replicator == nil || replicator.topology == nil {
		return "", liveReplicationTargetSelection{}, false
	}
	topology, fingerprint := replicator.topology.replicationRoutingGeneration()
	selection := liveReplicationTargetSelection{fingerprint: fingerprint}
	if len(topology.Nodes) == 0 {
		return "", selection, false
	}
	filterInactive := replicator.election != nil
	var inactive map[string]bool
	if filterInactive {
		inactive = replicator.election.inactiveNodesSnapshot(topology)
	}
	leader := ""

	if topology.Mode == TopologyModeFullReplica {
		primary := topology.Self
		if primary == "" {
			primary = topology.Nodes[0].ID
		}
		leader = appendLiveReplicationCandidate(&selection, topology.Nodes, inactive, filterInactive, replicator.self, primary, len(topology.Nodes), leader)
		for _, node := range topology.Nodes {
			if node.ID != primary {
				leader = appendLiveReplicationCandidate(&selection, topology.Nodes, inactive, filterInactive, replicator.self, node.ID, len(topology.Nodes), leader)
			}
		}
		selection.sortMultiple()
		return leader, selection, true
	}

	shards := topology.Shards
	if len(shards) == 0 {
		return "", selection, false
	}
	shardIndex := 0
	if topology.BucketCount > 0 {
		bucket := hashKeyToBucket(key, topology.BucketCount)
		selected, ok := replicationRoutingShardIndexForBucket(topology, bucket, shards)
		if !ok {
			return "", selection, false
		}
		shardIndex = selected
	} else {
		shardIndex = hashKeyToShardIndex(key, len(shards))
	}
	shard := shards[shardIndex]
	capacity := 1 + len(shard.Replicas)
	leader = appendLiveReplicationCandidate(&selection, topology.Nodes, inactive, filterInactive, replicator.self, shard.Primary, capacity, leader)
	for _, replica := range shard.Replicas {
		leader = appendLiveReplicationCandidate(&selection, topology.Nodes, inactive, filterInactive, replicator.self, replica, capacity, leader)
	}
	selection.sortMultiple()
	return leader, selection, true
}

func appendLiveReplicationCandidate(selection *liveReplicationTargetSelection, nodes []TopologyNode, inactive map[string]bool, filterInactive bool, self string, nodeID string, capacity int, leader string) string {
	if filterInactive && inactive[nodeID] {
		return leader
	}
	if leader == "" {
		leader = nodeID
	}
	if nodeID == self {
		return leader
	}
	node, ok := normalizedTopologyNode(nodes, nodeID)
	if ok {
		selection.append(node, capacity)
	}
	return leader
}

func (replicator *HTTPReplicator) replicationTargets(route ElectionKeyRoute) []TopologyNode {
	if replicator.topology == nil {
		return nil
	}
	topology, _ := replicator.topology.replicationRoutingGeneration()
	inactive := replicator.election.inactiveNodesSnapshot(topology)
	owners := route.Route.Owners
	if len(owners) == 0 {
		owners = routeOwners(route.Route.Shard)
	}

	targets := make([]TopologyNode, 0, len(owners))
	seen := map[string]bool{}
	for _, nodeID := range owners {
		nodeID = strings.TrimSpace(nodeID)
		if nodeID == "" || nodeID == replicator.self || seen[nodeID] {
			continue
		}
		if inactive[nodeID] {
			continue
		}
		node, ok := normalizedTopologyNode(topology.Nodes, nodeID)
		if !ok {
			continue
		}
		seen[nodeID] = true
		targets = append(targets, node)
	}
	sortReplicationTargets(targets)
	return targets
}

func (replicator *HTTPReplicator) executeReplicationTarget(ctx context.Context, target TopologyNode, payload CacheCommandRequest) ReplicationTargetResult {
	if result, allowed, state := replicator.beforeReplicationTarget(target); !allowed {
		return result
	} else {
		startedAt := time.Now()
		result := replicator.postReplicationCommand(ctx, target, payload)
		replicator.recordReplicationTargetLatency(target, time.Since(startedAt))
		return replicator.afterReplicationTarget(target, state, result)
	}
}

func (replicator *HTTPReplicator) executeReplicationSyncTarget(ctx context.Context, target TopologyNode, payloads []replicationSyncPayload, command string, source string, sequence uint64, fingerprint string) ReplicationTargetResult {
	return replicator.executeReplicationSyncTargetBatch(ctx, target, replicationSyncPayloadBatch{inline: payloads}, command, source, sequence, fingerprint)
}

func (replicator *HTTPReplicator) executeReplicationSyncTargetBatch(ctx context.Context, target TopologyNode, payloads replicationSyncPayloadBatch, command string, source string, sequence uint64, fingerprint string) ReplicationTargetResult {
	if result, allowed, state := replicator.beforeReplicationTarget(target); !allowed {
		return result
	} else {
		startedAt := time.Now()
		result := replicator.postReplicationCommandWithBody(
			ctx,
			target,
			func(message string) bool {
				return replicationResponseRejectsTypedCommand(replicationBatchEnvelopeCommand, true, message)
			},
			func() (io.Reader, string, string, error) {
				return replicationSyncBatchRequestBodyBatchWithMetadata(payloads, command, replicationSyncBatchMetadata{
					source: source, sequence: sequence, fingerprint: fingerprint,
					fencingToken: replicator.currentReplicationFencingToken(), schema: replicator.currentReplicationSchema(),
				}, minCompressedReplicationRequestBytes)
			},
		)
		replicator.recordReplicationTargetLatency(target, time.Since(startedAt))
		return replicator.afterReplicationTarget(target, state, result)
	}
}

func (replicator *HTTPReplicator) executeReplicationTargetBatch(ctx context.Context, target TopologyNode, payloads []CacheCommandRequest) ReplicationTargetResult {
	replicator.recordReplicationBatchSize(target, len(payloads))
	if len(payloads) == 1 {
		payload := payloads[0]
		if replicator.wireFormat == CommandWireFormatJSON {
			legacy, err := replicationLegacyPayload(payload)
			if err != nil {
				return ReplicationTargetResult{Node: target.ID, Address: target.Address, Error: err.Error()}
			}
			return replicator.executeReplicationTarget(ctx, target, legacy)
		}
		result := replicator.executeReplicationTarget(ctx, target, payload)
		if !result.UnsupportedTypedReplication {
			return result
		}
		if normalizedCommand(payload.Command) == replicationSetCompactCommand {
			v2, err := replicationBinaryV2Payload(payload)
			if err != nil {
				return ReplicationTargetResult{Node: target.ID, Address: target.Address, Error: err.Error()}
			}
			result = replicator.executeReplicationTarget(ctx, target, v2)
			if !result.UnsupportedTypedReplication {
				return result
			}
			payload = v2
		}
		legacy, err := replicationLegacyPayload(payload)
		if err != nil {
			return ReplicationTargetResult{Node: target.ID, Address: target.Address, Error: err.Error()}
		}
		return replicator.executeReplicationTarget(ctx, target, legacy)
	}
	if replicator.wireFormat == CommandWireFormatJSON {
		legacyPayload, err := replicationBatchPayload(payloads)
		if err != nil {
			return ReplicationTargetResult{Node: target.ID, Address: target.Address, Error: err.Error()}
		}
		return replicator.executeReplicationTarget(ctx, target, legacyPayload)
	}
	payload, err := replicationBatchEnvelopePayload(payloads)
	if err != nil {
		return ReplicationTargetResult{
			Node:    target.ID,
			Address: target.Address,
			Error:   err.Error(),
		}
	}
	result := replicator.executeReplicationTarget(ctx, target, payload)
	if !result.UnsupportedTypedReplication {
		return result
	}
	if replicationPayloadsContainCompact(payloads) {
		payloads, err = replicationBinaryV2Payloads(payloads)
		if err != nil {
			return ReplicationTargetResult{Node: target.ID, Address: target.Address, Error: err.Error()}
		}
		payload, err = replicationBatchEnvelopePayload(payloads)
		if err != nil {
			return ReplicationTargetResult{Node: target.ID, Address: target.Address, Error: err.Error()}
		}
		result = replicator.executeReplicationTarget(ctx, target, payload)
		if !result.UnsupportedTypedReplication {
			return result
		}
	}
	legacyPayload, err := replicationBatchPayload(payloads)
	if err != nil {
		return ReplicationTargetResult{
			Node:    target.ID,
			Address: target.Address,
			Error:   err.Error(),
		}
	}
	return replicator.executeReplicationTarget(ctx, target, legacyPayload)
}

func (replicator *HTTPReplicator) executeDeferredReplicationTargetBatch(ctx context.Context, target TopologyNode, payloads []CacheCommandRequest, source string, fingerprint string) ReplicationTargetResult {
	replicator.recordReplicationBatchSize(target, len(payloads))
	if len(payloads) == 0 {
		return ReplicationTargetResult{Node: target.ID, Address: target.Address, Error: "hatriecache: empty replication batch"}
	}
	if len(payloads) == 1 {
		payload := replicator.annotateReplicationPayloadWithMetadata(payloads[0], source, fingerprint)
		if replicator.wireFormat == CommandWireFormatJSON {
			legacy, err := replicationLegacyPayload(payload)
			if err != nil {
				return ReplicationTargetResult{Node: target.ID, Address: target.Address, Error: err.Error()}
			}
			return replicator.executeReplicationTarget(ctx, target, legacy)
		}
		result := replicator.executeReplicationTarget(ctx, target, payload)
		if !result.UnsupportedTypedReplication {
			return result
		}
		if normalizedCommand(payload.Command) == replicationSetCompactCommand {
			v2, err := replicationBinaryV2Payload(payload)
			if err != nil {
				return ReplicationTargetResult{Node: target.ID, Address: target.Address, Error: err.Error()}
			}
			result = replicator.executeReplicationTarget(ctx, target, v2)
			if !result.UnsupportedTypedReplication {
				return result
			}
			payload = v2
		}
		legacy, err := replicationLegacyPayload(payload)
		if err != nil {
			return ReplicationTargetResult{Node: target.ID, Address: target.Address, Error: err.Error()}
		}
		return replicator.executeReplicationTarget(ctx, target, legacy)
	}

	if replicator.wireFormat == CommandWireFormatJSON {
		legacyPayload, err := replicator.deferredReplicationLegacyBatchPayload(payloads, source, fingerprint)
		if err != nil {
			return ReplicationTargetResult{Node: target.ID, Address: target.Address, Error: err.Error()}
		}
		return replicator.executeReplicationTarget(ctx, target, legacyPayload)
	}

	sequence := replicator.nextReplicationSequence()
	payload := replicationBatchEnvelopePayloadWithMetadataAndSchemaAndFencingToken(payloads, source, sequence, fingerprint, replicator.currentReplicationSchema(), replicator.currentReplicationFencingToken())
	result := replicator.executeReplicationTarget(ctx, target, payload)
	if !result.UnsupportedTypedReplication {
		return result
	}
	if replicationPayloadsContainCompact(payloads) {
		v2Payloads, err := replicationBinaryV2Payloads(payloads)
		if err != nil {
			return ReplicationTargetResult{Node: target.ID, Address: target.Address, Error: err.Error()}
		}
		result = replicator.executeReplicationTarget(ctx, target, replicationBatchEnvelopePayloadWithMetadataAndSchemaAndFencingToken(v2Payloads, source, sequence, fingerprint, replicator.currentReplicationSchema(), replicator.currentReplicationFencingToken()))
		if !result.UnsupportedTypedReplication {
			return result
		}
		payloads = v2Payloads
	}
	legacyPayload, err := replicator.deferredReplicationLegacyBatchPayload(payloads, source, fingerprint)
	if err != nil {
		return ReplicationTargetResult{Node: target.ID, Address: target.Address, Error: err.Error()}
	}
	return replicator.executeReplicationTarget(ctx, target, legacyPayload)
}

func (replicator *HTTPReplicator) executeDeferredReplicationSyncTargetBatch(ctx context.Context, target TopologyNode, payloads []replicationSyncPayload, source string, fingerprint string) ReplicationTargetResult {
	return replicator.executeDeferredReplicationSyncTargetBatchSource(ctx, target, replicationSyncPayloadBatch{inline: payloads}, source, fingerprint)
}

func (replicator *HTTPReplicator) executeDeferredReplicationSyncTargetBatchSource(ctx context.Context, target TopologyNode, payloads replicationSyncPayloadBatch, source string, fingerprint string) ReplicationTargetResult {
	if payloads.len() <= 1 {
		return replicator.executeDeferredReplicationTargetBatch(ctx, target, replicationSyncPayloadBatchToCommandRequests(payloads, replicationSetCompactCommand), source, fingerprint)
	}
	replicator.recordReplicationBatchSize(target, payloads.len())
	if replicator.wireFormat == CommandWireFormatJSON {
		legacyPayload, err := replicator.deferredReplicationLegacyBatchPayload(replicationSyncPayloadBatchToCommandRequests(payloads, replicationSetCompactCommand), source, fingerprint)
		if err != nil {
			return ReplicationTargetResult{Node: target.ID, Address: target.Address, Error: err.Error()}
		}
		return replicator.executeReplicationTarget(ctx, target, legacyPayload)
	}

	sequence := replicator.nextReplicationSequence()
	result := replicator.executeReplicationSyncTargetBatch(ctx, target, payloads, replicationSetCompactCommand, source, sequence, fingerprint)
	if !result.UnsupportedTypedReplication {
		return result
	}
	v2Payloads, err := replicationSyncPayloadBatchV2(payloads)
	if err != nil {
		return ReplicationTargetResult{Node: target.ID, Address: target.Address, Error: err.Error()}
	}
	result = replicator.executeReplicationSyncTarget(ctx, target, v2Payloads, replicationSetBinaryCommand, source, sequence, fingerprint)
	if !result.UnsupportedTypedReplication {
		return result
	}
	legacyPayload, err := replicator.deferredReplicationLegacyBatchPayload(replicationSyncPayloadsToCommandRequests(v2Payloads, replicationSetBinaryCommand), source, fingerprint)
	if err != nil {
		return ReplicationTargetResult{Node: target.ID, Address: target.Address, Error: err.Error()}
	}
	return replicator.executeReplicationTarget(ctx, target, legacyPayload)
}

func replicationSyncPayloadsToCommandRequests(payloads []replicationSyncPayload, command string) []CacheCommandRequest {
	return replicationSyncPayloadBatchToCommandRequests(replicationSyncPayloadBatch{inline: payloads}, command)
}

func replicationSyncPayloadBatchToCommandRequests(payloads replicationSyncPayloadBatch, command string) []CacheCommandRequest {
	requests := make([]CacheCommandRequest, payloads.len())
	for idx := 0; idx < payloads.len(); idx++ {
		payload := payloads.payload(idx)
		requests[idx] = CacheCommandRequest{Command: command, Key: payload.key, BinaryValue: payload.binaryValue}
	}
	return requests
}

func replicationSyncPayloadsV2(payloads []replicationSyncPayload) ([]replicationSyncPayload, error) {
	return replicationSyncPayloadBatchV2(replicationSyncPayloadBatch{inline: payloads})
}

func replicationSyncPayloadBatchV2(payloads replicationSyncPayloadBatch) ([]replicationSyncPayload, error) {
	v2 := make([]replicationSyncPayload, payloads.len())
	for idx := 0; idx < payloads.len(); idx++ {
		payload := payloads.payload(idx)
		converted, err := replicationBinaryV2Payload(CacheCommandRequest{
			Command: replicationSetCompactCommand, Key: payload.key, BinaryValue: payload.binaryValue,
		})
		if err != nil {
			return nil, fmt.Errorf("replication V2 payload %d: %w", idx, err)
		}
		v2[idx] = replicationSyncPayload{key: converted.Key, binaryValue: converted.BinaryValue}
	}
	return v2, nil
}

func (replicator *HTTPReplicator) deferredReplicationLegacyBatchPayload(payloads []CacheCommandRequest, source string, fingerprint string) (CacheCommandRequest, error) {
	annotated := make([]CacheCommandRequest, len(payloads))
	for idx, payload := range payloads {
		annotated[idx] = replicator.annotateReplicationPayloadWithMetadata(payload, source, fingerprint)
	}
	return replicationBatchPayload(annotated)
}

func replicationBatchPayload(payloads []CacheCommandRequest) (CacheCommandRequest, error) {
	batch := make([]CacheCommandRequest, len(payloads))
	for idx, payload := range payloads {
		legacy, err := replicationLegacyPayload(payload)
		if err != nil {
			return CacheCommandRequest{}, fmt.Errorf("replication batch payload %d: %w", idx, err)
		}
		batch[idx] = legacy
	}
	return CacheCommandRequest{
		Command: "INTERNALBATCH",
		Batch:   batch,
	}, nil
}

func replicationLegacyPayload(payload CacheCommandRequest) (CacheCommandRequest, error) {
	payload, err := replicationBinaryV2Payload(payload)
	if err != nil {
		return CacheCommandRequest{}, err
	}
	if normalizedCommand(payload.Command) != replicationSetBinaryCommand {
		return payload, nil
	}
	operation, err := commandSnapshotBinaryOperation(strings.TrimSpace(payload.Key), payload.BinaryValue)
	if err != nil {
		return CacheCommandRequest{}, err
	}
	data, err := marshalSnapshotEntryJSON(operation.entry)
	if err != nil {
		return CacheCommandRequest{}, err
	}
	payload.Command = "INTERNALSET"
	payload.Value = string(data)
	payload.BinaryValue = nil
	return payload, nil
}

func replicationBinaryV2Payload(payload CacheCommandRequest) (CacheCommandRequest, error) {
	if normalizedCommand(payload.Command) != replicationSetCompactCommand {
		return payload, nil
	}
	entry, err := unmarshalReplicationValueBinary(strings.TrimSpace(payload.Key), payload.BinaryValue)
	if err != nil {
		return CacheCommandRequest{}, err
	}
	data, err := marshalLevelDBEntry(entry, StorageFormatBinary)
	if err != nil {
		return CacheCommandRequest{}, err
	}
	payload.Command = replicationSetBinaryCommand
	payload.BinaryValue = data
	return payload, nil
}

func replicationPayloadsContainCompact(payloads []CacheCommandRequest) bool {
	for _, payload := range payloads {
		if normalizedCommand(payload.Command) == replicationSetCompactCommand {
			return true
		}
	}
	return false
}

func replicationBinaryV2Payloads(payloads []CacheCommandRequest) ([]CacheCommandRequest, error) {
	v2 := make([]CacheCommandRequest, len(payloads))
	for idx, payload := range payloads {
		converted, err := replicationBinaryV2Payload(payload)
		if err != nil {
			return nil, fmt.Errorf("replication V2 payload %d: %w", idx, err)
		}
		v2[idx] = converted
	}
	return v2, nil
}

func replicationBatchEnvelopePayload(payloads []CacheCommandRequest) (CacheCommandRequest, error) {
	batch := make([]CacheCommandRequest, len(payloads))
	var source string
	var fingerprint string
	var sequence uint64
	var fencingToken uint64
	var schema ReplicationSchemaContract
	for idx, payload := range payloads {
		payloadSource, payloadSequence, payloadFingerprint := replicationSafetyMetadata(payload)
		payloadFencingToken, _, err := replicationFencingToken(payload)
		if err != nil {
			return CacheCommandRequest{}, fmt.Errorf("hatriecache: invalid replication fencing token in batch payload %d: %w", idx, err)
		}
		payloadSchema, _, err := replicationSchemaMetadata(payload)
		if err != nil {
			return CacheCommandRequest{}, fmt.Errorf("hatriecache: invalid replication schema contract in batch payload %d: %w", idx, err)
		}
		if idx == 0 {
			source = payloadSource
			fingerprint = payloadFingerprint
			fencingToken = payloadFencingToken
			schema = payloadSchema
		} else if payloadSource != source || payloadFingerprint != fingerprint || payloadFencingToken != fencingToken || payloadSchema != schema {
			return CacheCommandRequest{}, errors.New("hatriecache: replication batch metadata mismatch")
		}
		if payloadSequence > sequence {
			sequence = payloadSequence
		}
		payload.Pairs = commandPairsWithoutReplicationMetadata(payload.Pairs)
		batch[idx] = payload
	}
	pairs := Map{}
	if source != "" {
		pairs[replicationMetaSourceNode] = source
	}
	if sequence > 0 {
		pairs[replicationMetaSequence] = strconv.FormatUint(sequence, 10)
	}
	if fingerprint != "" {
		pairs[replicationMetaTopologyFingerprint] = fingerprint
	}
	if fencingToken > 0 {
		pairs[replicationMetaFencingToken] = strconv.FormatUint(fencingToken, 10)
	}
	for key, value := range replicationSchemaMetadataPairs(schema) {
		pairs[key] = value
	}
	if len(pairs) == 0 {
		pairs = nil
	}
	return CacheCommandRequest{
		Command: replicationBatchEnvelopeCommand,
		Pairs:   pairs,
		Batch:   batch,
	}, nil
}

func replicationBatchEnvelopePayloadWithMetadata(payloads []CacheCommandRequest, source string, sequence uint64, fingerprint string) CacheCommandRequest {
	return replicationBatchEnvelopePayloadWithMetadataAndSchemaAndFencingToken(payloads, source, sequence, fingerprint, ReplicationSchemaContract{}, 0)
}

func replicationBatchEnvelopePayloadWithMetadataAndFencingToken(payloads []CacheCommandRequest, source string, sequence uint64, fingerprint string, fencingToken uint64) CacheCommandRequest {
	return replicationBatchEnvelopePayloadWithMetadataAndSchemaAndFencingToken(payloads, source, sequence, fingerprint, ReplicationSchemaContract{}, fencingToken)
}

func replicationBatchEnvelopePayloadWithMetadataAndSchemaAndFencingToken(payloads []CacheCommandRequest, source string, sequence uint64, fingerprint string, schema ReplicationSchemaContract, fencingToken uint64) CacheCommandRequest {
	pairs := replicationMetadataPairsWithSchema(source, sequence, fingerprint, schema)
	if fencingToken > 0 {
		if pairs == nil {
			pairs = Map{}
		}
		pairs[replicationMetaFencingToken] = strconv.FormatUint(fencingToken, 10)
	}
	return CacheCommandRequest{
		Command: replicationBatchEnvelopeCommand,
		Pairs:   pairs,
		Batch:   payloads,
	}
}

func replicationMetadataPairs(source string, sequence uint64, fingerprint string) Map {
	return replicationMetadataPairsWithSchema(source, sequence, fingerprint, ReplicationSchemaContract{})
}

func replicationMetadataPairsWithSchema(source string, sequence uint64, fingerprint string, schema ReplicationSchemaContract) Map {
	pairs := Map{}
	if source != "" {
		pairs[replicationMetaSourceNode] = source
	}
	if sequence > 0 {
		pairs[replicationMetaSequence] = strconv.FormatUint(sequence, 10)
	}
	if fingerprint != "" {
		pairs[replicationMetaTopologyFingerprint] = fingerprint
	}
	for key, value := range replicationSchemaMetadataPairs(schema) {
		pairs[key] = value
	}
	if len(pairs) == 0 {
		return nil
	}
	return pairs
}

func commandPairsWithoutReplicationMetadata(pairs Map) Map {
	remaining := len(pairs)
	for _, key := range []string{replicationMetaSourceNode, replicationMetaSequence, replicationMetaTopologyFingerprint, replicationMetaFencingToken, replicationMetaSchemaVersion, replicationMetaSchemaFingerprint} {
		if _, ok := pairs[key]; ok {
			remaining--
		}
	}
	if remaining <= 0 {
		return nil
	}
	out := make(Map, remaining)
	for key, value := range pairs {
		switch key {
		case replicationMetaSourceNode, replicationMetaSequence, replicationMetaTopologyFingerprint, replicationMetaFencingToken, replicationMetaSchemaVersion, replicationMetaSchemaFingerprint:
			continue
		default:
			out[key] = value
		}
	}
	return out
}

func (replicator *HTTPReplicator) beforeReplicationTarget(target TopologyNode) (ReplicationTargetResult, bool, string) {
	result := ReplicationTargetResult{
		Node:    target.ID,
		Address: target.Address,
	}
	if !replicator.replicationCircuitBreakerEnabled() {
		return result, true, replicationCircuitClosed
	}
	node := replicationCircuitBreakerNode(target)
	if node == "" {
		return result, true, replicationCircuitClosed
	}
	now := time.Now().UTC()
	replicator.mu.Lock()
	defer replicator.mu.Unlock()
	state := replicator.breakers[node]
	decision := hatReplication.BeforeAttempt(replicationBreakerSnapshot(state), replicationBreakerConfig(replicator), now)
	switch state.state {
	case replicationCircuitOpen:
		if !decision.Allowed {
			result.CircuitOpen = true
			result.CircuitState = replicationCircuitOpen
			result.CircuitOpenUntil = cloneTimePtr(state.openUntil)
			result.Error = "replication circuit breaker open"
			return result, false, replicationCircuitOpen
		}
		state.state = string(decision.State)
		replicator.breakers[node] = state
		replicator.recordReplicationCircuitTransition(target, replicationCircuitHalfOpen)
		return result, true, replicationCircuitHalfOpen
	case replicationCircuitHalfOpen:
		result.CircuitOpen = true
		result.CircuitState = replicationCircuitHalfOpen
		result.CircuitOpenUntil = cloneTimePtr(state.openUntil)
		result.Error = "replication circuit breaker half-open probe in progress"
		return result, false, replicationCircuitHalfOpen
	default:
		return result, true, replicationCircuitClosed
	}
}

func (replicator *HTTPReplicator) afterReplicationTarget(target TopologyNode, attemptState string, result ReplicationTargetResult) ReplicationTargetResult {
	if result.UnsupportedTypedReplication {
		return result
	}
	if !replicator.replicationCircuitBreakerEnabled() {
		return result
	}
	node := replicationCircuitBreakerNode(target)
	if node == "" {
		return result
	}
	now := time.Now().UTC()
	replicator.mu.Lock()
	defer replicator.mu.Unlock()
	if result.OK {
		result.CircuitState = replicationCircuitClosed
		if existing, ok := replicator.breakers[node]; ok {
			updated, transitioned := hatReplication.RecordSuccess(replicationBreakerSnapshot(existing), now)
			if transitioned {
				replicator.recordReplicationCircuitTransition(target, replicationCircuitClosed)
			}
			existing = replicationBreakerState(updated)
			if existing.lastFailureAt == nil {
				delete(replicator.breakers, node)
			} else {
				replicator.breakers[node] = existing
			}
		}
		return result
	}

	state := replicator.breakers[node]
	updated, transitioned := hatReplication.RecordFailure(replicationBreakerSnapshot(state), replicationBreakerConfig(replicator), hatReplication.CircuitState(attemptState), replicationTargetFailureReason(result), now)
	state = replicationBreakerState(updated)
	if state.state == replicationCircuitOpen {
		result.CircuitOpen = true
		result.CircuitState = replicationCircuitOpen
		result.CircuitOpenUntil = cloneTimePtr(state.openUntil)
		if transitioned {
			replicator.recordReplicationCircuitTransition(target, replicationCircuitOpen)
		}
	} else {
		state.state = replicationCircuitClosed
		result.CircuitState = replicationCircuitClosed
	}
	replicator.breakers[node] = state
	return result
}

func replicationBreakerConfig(replicator *HTTPReplicator) hatReplication.CircuitBreakerConfig {
	return hatReplication.CircuitBreakerConfig{Failures: replicator.breakerFailures, Cooldown: replicator.breakerCooldown}
}

// Both conversions stay under replicator.mu. The policy reads timestamps
// or replaces their pointers, never mutating the time values. Keep copies
// at the public result boundary where callers can modify them.
func replicationBreakerSnapshot(state replicationCircuitBreakerState) hatReplication.CircuitBreakerSnapshot {
	return hatReplication.CircuitBreakerSnapshot{
		State:             hatReplication.CircuitState(state.state),
		Failures:          state.failures,
		OpenedAt:          state.openedAt,
		OpenUntil:         state.openUntil,
		LastFailureAt:     state.lastFailureAt,
		LastSuccessAt:     state.lastSuccessAt,
		LastFailureReason: state.lastFailureReason,
	}
}

func replicationBreakerState(snapshot hatReplication.CircuitBreakerSnapshot) replicationCircuitBreakerState {
	return replicationCircuitBreakerState{
		state:             string(snapshot.State),
		failures:          snapshot.Failures,
		openedAt:          snapshot.OpenedAt,
		openUntil:         snapshot.OpenUntil,
		lastFailureAt:     snapshot.LastFailureAt,
		lastSuccessAt:     snapshot.LastSuccessAt,
		lastFailureReason: snapshot.LastFailureReason,
	}
}

func (replicator *HTTPReplicator) replicationCircuitBreakerEnabled() bool {
	return replicator != nil && replicator.breakerFailures > 0 && replicator.breakerCooldown > 0
}

func replicationCircuitBreakerNode(target TopologyNode) string {
	if node := strings.TrimSpace(target.ID); node != "" {
		return node
	}
	return strings.TrimSpace(target.Address)
}

func replicationTargetFailureReason(result ReplicationTargetResult) string {
	if result.Error != "" {
		return result.Error
	}
	if result.Status != 0 {
		return fmt.Sprintf("target returned HTTP %d", result.Status)
	}
	return "replication target delivery failed"
}

func (replicator *HTTPReplicator) postReplicationCommand(ctx context.Context, target TopologyNode, payload CacheCommandRequest) ReplicationTargetResult {
	return replicator.postReplicationCommandWithBody(
		ctx,
		target,
		func(message string) bool { return replicationResponseRejectsTypedPayload(payload, message) },
		func() (io.Reader, string, string, error) {
			return replicationRequestBodyForFormat(payload, replicator.wireFormat)
		},
	)
}

func (replicator *HTTPReplicator) postReplicationCommandResponse(ctx context.Context, target TopologyNode, payload CacheCommandRequest, rejectsPayload func(string) bool) (ReplicationTargetResult, CacheCommandResponse) {
	return replicator.postReplicationCommandWithBodyResponse(
		ctx,
		target,
		rejectsPayload,
		func() (io.Reader, string, string, error) {
			return replicationRequestBodyForFormat(payload, replicator.wireFormat)
		},
	)
}

func (replicator *HTTPReplicator) postReplicationCommandWithBody(ctx context.Context, target TopologyNode, rejectsTypedPayload func(string) bool, requestBody func() (io.Reader, string, string, error)) ReplicationTargetResult {
	result, _ := replicator.postReplicationCommandWithBodyResponse(ctx, target, rejectsTypedPayload, requestBody)
	return result
}

func (replicator *HTTPReplicator) postReplicationCommandWithBodyResponse(ctx context.Context, target TopologyNode, rejectsTypedPayload func(string) bool, requestBody func() (io.Reader, string, string, error)) (ReplicationTargetResult, CacheCommandResponse) {
	ctx = replicationContext(ctx)
	result := ReplicationTargetResult{
		Node:    target.ID,
		Address: target.Address,
	}
	if err := ctx.Err(); err != nil {
		result.Error = err.Error()
		return result, CacheCommandResponse{}
	}
	endpoint, err := replicationEndpoint(target.Address)
	if err != nil {
		result.Error = err.Error()
		return result, CacheCommandResponse{}
	}
	postCtx := ctx
	cancel := func() {}
	if replicator.timeout > 0 {
		postCtx, cancel = context.WithTimeout(ctx, replicator.timeout)
	}
	defer cancel()

	body, contentType, contentEncoding, err := requestBody()
	if err != nil {
		result.Error = err.Error()
		return result, CacheCommandResponse{}
	}
	req, err := http.NewRequestWithContext(postCtx, http.MethodPost, endpoint, body)
	if err != nil {
		if closer, ok := body.(io.Closer); ok {
			_ = closer.Close()
		}
		result.Error = err.Error()
		return result, CacheCommandResponse{}
	}
	if replicator.protocolVersions.Min != 0 || replicator.protocolVersions.Max != 0 {
		req.Header.Set(hatCommand.HeaderProtocolVersion, replicator.protocolVersions.String())
	}
	transportOwnsClose := false
	if _, ok := req.Body.(interface{ TransportOwnsClose() }); ok {
		transportOwnsClose = true
	}
	wireBytes := new(atomic.Uint64)
	req.Body = &replicationCountingReadCloser{body: req.Body, bytes: wireBytes}
	if req.GetBody != nil {
		getBody := req.GetBody
		req.GetBody = func() (io.ReadCloser, error) {
			body, err := getBody()
			if err != nil {
				return nil, err
			}
			return &replicationCountingReadCloser{body: body, bytes: wireBytes}, nil
		}
	}
	defer func() {
		if transportOwnsClose {
			return
		}
		_ = req.Body.Close()
	}()
	defer func() {
		replicator.recordReplicationWireBytes(target, wireBytes.Load(), contentEncoding)
	}()
	req.Header.Set("Accept", contentType)
	req.Header.Set("Content-Type", contentType)
	if replicator.authToken != "" {
		req.Header.Set("Authorization", "Bearer "+replicator.authToken)
		req.Header.Set("X-Hatrie-Replication-Token", replicator.authToken)
	}
	if contentEncoding != "" {
		req.Header.Set("Content-Encoding", contentEncoding)
	}
	hatTrace.InjectHTTP(postCtx, req.Header)
	resp, err := replicator.client.Do(req)
	if err != nil {
		_ = req.Body.Close()
		result.Error = err.Error()
		return result, CacheCommandResponse{}
	}
	defer drainAndClose(resp.Body)

	result.Status = resp.StatusCode
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		result.Error = resp.Status
		return result, CacheCommandResponse{}
	}
	commandResponse, err := decodeReplicationCommandResponseWire(resp.Body, resp.Header.Get("Content-Type"))
	if err != nil {
		result.Error = err.Error()
		return result, CacheCommandResponse{}
	}
	if !commandResponse.OK {
		result.Error = commandResponse.Message
		if rejectsTypedPayload != nil {
			result.UnsupportedTypedReplication = rejectsTypedPayload(commandResponse.Message)
		}
		return result, commandResponse
	}
	result.OK = true
	return result, commandResponse
}

func replicationResponseRejectsTypedPayload(payload CacheCommandRequest, message string) bool {
	command := normalizedCommand(payload.Command)
	hasTypedChild := false
	for _, child := range payload.Batch {
		childCommand := normalizedCommand(child.Command)
		if childCommand == replicationSetBinaryCommand || childCommand == replicationSetCompactCommand {
			hasTypedChild = true
			break
		}
	}
	return replicationResponseRejectsTypedCommand(command, hasTypedChild, message)
}

func replicationResponseRejectsTypedCommand(command string, hasTypedChild bool, message string) bool {
	command = normalizedCommand(command)
	if command != replicationSetBinaryCommand && command != replicationSetCompactCommand && command != replicationBatchEnvelopeCommand {
		return false
	}
	if message == "unsupported command" {
		return true
	}
	if command != replicationBatchEnvelopeCommand || !strings.HasPrefix(message, "internal replication batch value ") || !strings.HasSuffix(message, " must be INTERNALSET or INTERNALDEL") {
		return false
	}
	return hasTypedChild
}

func decodeReplicationCommandResponse(body io.Reader) (CacheCommandResponse, error) {
	return decodeReplicationCommandResponseWire(body, commandWireContentTypeJSON)
}

func decodeReplicationCommandResponseWire(body io.Reader, contentType string) (CacheCommandResponse, error) {
	return decodeCommandResponseWire(body, contentType, maxHTTPReplicationResponseBytes)
}

func replicationRequestBody(payload CacheCommandRequest) (io.Reader, string, error) {
	body, _, contentEncoding, err := replicationRequestBodyForFormat(payload, CommandWireFormatJSON)
	return body, contentEncoding, err
}

func replicationRequestBodyForFormat(payload CacheCommandRequest, format CommandWireFormat) (io.Reader, string, string, error) {
	estimatedBytes := estimatedReplicationRequestBytes(payload)
	body, contentType, contentEncoding, err := commandRequestBody(payload, format, estimatedBytes, minCompressedReplicationRequestBytes)
	if err == nil || format != CommandWireFormatProtobuf || !errors.Is(err, ErrUnsupportedCommandWireProtobufValue) {
		return body, contentType, contentEncoding, err
	}
	return commandRequestBody(payload, CommandWireFormatJSON, estimatedBytes, minCompressedReplicationRequestBytes)
}

func estimatedReplicationRequestBytes(payload CacheCommandRequest) int {
	return estimatedReplicationRequestBytesWithin(payload, minCompressedReplicationRequestBytes)
}

func estimatedReplicationRequestBytesWithin(payload CacheCommandRequest, threshold int) int {
	if threshold <= 0 {
		threshold = int(^uint(0) >> 1)
	}
	estimate := 64 +
		jsonwire.EstimateJSONStringBytes(payload.Command) +
		jsonwire.EstimateJSONStringBytes(payload.Key) +
		jsonwire.EstimateJSONStringBytes(payload.Value) +
		jsonwire.EstimateJSONStringBytes(payload.Subkey)
	estimate = jsonwire.AddEstimate(estimate, len(payload.BinaryValue), threshold)
	if estimate >= threshold {
		return threshold
	}
	for _, value := range payload.Values {
		estimate = jsonwire.AddEstimate(estimate, jsonwire.EstimateJSONValueBytes(value, threshold), threshold)
		if estimate >= threshold {
			return threshold
		}
	}
	for key, value := range payload.Pairs {
		estimate = jsonwire.AddEstimate(estimate, jsonwire.EstimateJSONStringBytes(key)+1, threshold)
		if estimate >= threshold {
			return threshold
		}
		estimate = jsonwire.AddEstimate(estimate, jsonwire.EstimateJSONValueBytes(value, threshold), threshold)
		if estimate >= threshold {
			return threshold
		}
	}
	for _, payload := range payload.Batch {
		estimate = jsonwire.AddEstimate(estimate, estimatedReplicationRequestBytesWithin(payload, threshold), threshold)
		if estimate >= threshold {
			return threshold
		}
	}
	if payload.Priority != nil {
		estimate = addEstimatedOptionalCommandInt64(estimate, payload.Priority, threshold)
	}
	if payload.TTLSeconds != nil {
		estimate = addEstimatedOptionalCommandInt64(estimate, payload.TTLSeconds, threshold)
	}
	if payload.UnixSeconds != nil {
		estimate = addEstimatedOptionalCommandInt64(estimate, payload.UnixSeconds, threshold)
	}
	return estimate
}

func addEstimatedOptionalCommandInt64(estimate int, value *int64, threshold int) int {
	if value == nil {
		return estimate
	}
	return jsonwire.AddEstimate(estimate, jsonwire.EstimateJSONValueBytes(*value, threshold), threshold)
}

func drainAndClose(body io.ReadCloser) {
	if body == nil {
		return
	}
	_, _ = io.CopyN(io.Discard, body, maxHTTPResponseDrainBytes)
	_ = body.Close()
}

func replicationContext(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

func replicationCommandPayload(trie *HatTrie, key string, kind replicationPayloadKind) (CacheCommandRequest, bool) {
	if kind == replicationPayloadDelete {
		return CacheCommandRequest{Command: "INTERNALDEL", Key: key}, true
	}
	data, ok, err := trie.commandDumpEntryBinary(key)
	if err != nil || !ok || len(data) == 0 {
		return CacheCommandRequest{}, false
	}
	return CacheCommandRequest{Command: replicationSetCompactCommand, Key: key, BinaryValue: data}, true
}

func replicationCommandPayloadLocked(trie *HatTrie, key string, kind replicationPayloadKind) (CacheCommandRequest, bool) {
	if kind == replicationPayloadDelete {
		return CacheCommandRequest{Command: "INTERNALDEL", Key: key}, true
	}
	data, ok, err := trie.commandDumpEntryBinaryLocked(key)
	if err != nil || !ok || len(data) == 0 {
		return CacheCommandRequest{}, false
	}
	return CacheCommandRequest{Command: replicationSetCompactCommand, Key: key, BinaryValue: data}, true
}

func replicationSafetyMetadata(request CacheCommandRequest) (string, uint64, string) {
	source := commandPairString(request.Pairs, replicationMetaSourceNode)
	sequence := replicationSequenceFromPairs(request.Pairs)
	return source, sequence, commandPairString(request.Pairs, replicationMetaTopologyFingerprint)
}

func replicationSequenceFromPairs(pairs Map) uint64 {
	if value, ok := pairs[replicationMetaSequence]; ok {
		if parsed, err := commandUint64Value(value); err == nil {
			return parsed
		}
	}
	return 0
}

func replicationFencingToken(request CacheCommandRequest) (uint64, bool, error) {
	value, ok := request.Pairs[replicationMetaFencingToken]
	if !ok {
		return 0, false, nil
	}
	token, err := commandUint64Value(value)
	if err != nil {
		return 0, true, err
	}
	return token, true, nil
}

func commandPairString(pairs Map, key string) string {
	if len(pairs) == 0 {
		return ""
	}
	value, ok := pairs[key]
	if !ok {
		return ""
	}
	text, err := commandScalarString(value)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(text)
}

func replicationPayloadKindFor(request CacheCommandRequest, response CacheCommandResponse) replicationPayloadKind {
	if !response.OK {
		return replicationPayloadNone
	}
	command := normalizedCommand(request.Command)
	if command == "" || strings.TrimSpace(request.Key) == "" {
		return replicationPayloadNone
	}
	switch command {
	case "INTERNALSET", "INTERNALDEL":
		return replicationPayloadNone
	case "DEL":
		return replicationPayloadDelete
	}
	if !commandShouldJournal(request) {
		return replicationPayloadNone
	}
	return replicationPayloadSet
}

func replicationEndpoint(address string) (string, error) {
	address = strings.TrimSpace(address)
	if address == "" {
		return "", errors.New("replication target address is required")
	}
	if !strings.Contains(address, "://") {
		address = "http://" + address
	}
	parsed, err := url.Parse(address)
	if err != nil {
		return "", err
	}
	if parsed.Scheme == "" || parsed.Host == "" {
		return "", errors.New("replication target address is invalid")
	}
	parsed.Path = strings.TrimRight(parsed.Path, "/") + "/api/commands"
	parsed.RawQuery = ""
	parsed.Fragment = ""
	return parsed.String(), nil
}

func normalizedCommand(command string) string {
	command = strings.ToUpper(strings.TrimSpace(command))
	if canonical, ok := dottedCommandAliases[command]; ok {
		return canonical
	}
	return command
}

// dottedCommandAliases provides SQL/Redis-style collection names without
// changing the established wire command names. Keep it at normalization so
// HTTP, CLI, SQL, gRPC, and direct callers behave identically.
var dottedCommandAliases = map[string]string{
	"MAP.PUT": "PUTMAP", "MAP.PEEK": "PEEKMAP", "MAP.TAKE": "TAKEMAP",
	"SLICE.PUSH": "PUSHSLICE", "SLICE.POP": "POPSLICE", "SLICE.SHIFT": "SHIFTSLICE", "SLICE.HEAD": "HEADSLICE", "SLICE.TAIL": "TAILSLICE",
	"SET.ADD": "ADDSET", "SET.REM": "REMSET", "SET.HAS": "HASSET", "SET.GET": "GETSET",
	"PQ.PUSH": "PUSHPQ", "PQ.PEEK": "PEEKPQ", "PQ.POP": "POPPQ", "PQ.GET": "GETPQ",
	"BF.CREATE": "CREATEBF", "BF.ADD": "ADDBF", "BF.HAS": "HASBF", "BF.INFO": "INFOBF",
	"CF.CREATE": "CREATECF", "CF.ADD": "ADDCF", "CF.HAS": "HASCF", "CF.DEL": "DELCF", "CF.INFO": "INFOCF",
	"XF.CREATE": "CREATEXF", "XF.ADD": "ADDXF", "XF.BUILD": "BUILDXF", "XF.HAS": "HASXF", "XF.INFO": "INFOXF",
	"RB.CREATE": "CREATERB", "RB.ADD": "ADDRB", "RB.REM": "REMRB", "RB.HAS": "HASRB", "RB.COUNT": "COUNTRB", "RB.GET": "GETRB", "RB.INFO": "INFORB",
	"SB.CREATE": "CREATESB", "SB.ADD": "ADDSB", "SB.REM": "REMSB", "SB.HAS": "HASSB", "SB.COUNT": "COUNTSB", "SB.GET": "GETSB", "SB.INFO": "INFOSB",
	"RT.CREATE": "CREATERT", "RT.PUT": "PUTRT", "RT.GET": "GETRT", "RT.DEL": "DELRT", "RT.HAS": "HASRT", "RT.PREFIX": "PREFIXRT", "RT.INFO": "INFORT",
	"CMS.CREATE": "CREATECMS", "CMS.ADD": "ADDCMS", "CMS.EST": "ESTCMS", "CMS.INFO": "INFOCMS",
	"HLL.CREATE": "CREATEHLL", "HLL.ADD": "ADDHLL", "HLL.COUNT": "COUNTHLL", "HLL.INFO": "INFOHLL",
	"TOPK.CREATE": "CREATETOPK", "TOPK.ADD": "ADDTOPK", "TOPK.EST": "ESTTOPK", "TOPK.GET": "GETTOPK", "TOPK.INFO": "INFOTOPK",
	"RS.CREATE": "CREATERS", "RS.ADD": "ADDRS", "RS.GET": "GETRS", "RS.INFO": "INFORS",
	"Q.CREATE": "CREATEQ", "Q.ADD": "ADDQ", "Q.EST": "ESTQ", "Q.INFO": "INFOQ",
	"FW.CREATE": "CREATEFW", "FW.ADD": "ADDFW", "FW.GET": "GETFW", "FW.SUM": "SUMFW", "FW.RANGE": "RANGEFW", "FW.INFO": "INFOFW",
}

func topologyNodesByID(topology ClusterTopology) map[string]TopologyNode {
	nodes := make(map[string]TopologyNode, len(topology.Nodes))
	for _, node := range topology.Nodes {
		nodes[node.ID] = node
	}
	return nodes
}

func (replicator *HTTPReplicator) replicationCircuitBreakers() []ReplicationCircuitBreakerTarget {
	if replicator == nil {
		return nil
	}
	replicator.mu.RLock()
	defer replicator.mu.RUnlock()
	return replicator.replicationCircuitBreakersLocked()
}

func (replicator *HTTPReplicator) replicationCircuitBreakersLocked() []ReplicationCircuitBreakerTarget {
	if replicator == nil || len(replicator.breakers) == 0 {
		return nil
	}
	out := make([]ReplicationCircuitBreakerTarget, 0, len(replicator.breakers))
	for node, state := range replicator.breakers {
		if state.failures == 0 && state.state != replicationCircuitOpen && state.state != replicationCircuitHalfOpen {
			continue
		}
		publicState := state.state
		if publicState == "" {
			publicState = replicationCircuitClosed
		}
		opened, until := cloneReplicationTimePair(state.openedAt, state.openUntil)
		failure, success := cloneReplicationTimePair(state.lastFailureAt, state.lastSuccessAt)
		out = append(out, ReplicationCircuitBreakerTarget{
			Node:              node,
			State:             publicState,
			Failures:          state.failures,
			OpenedAt:          opened,
			OpenUntil:         until,
			LastFailureAt:     failure,
			LastSuccessAt:     success,
			LastFailureReason: state.lastFailureReason,
		})
	}
	// At most three comparisons for a small set of visible breakers.
	if len(out) <= 3 {
		for i := 1; i < len(out); i++ {
			for j := i; j > 0 && out[j].Node < out[j-1].Node; j-- {
				out[j-1], out[j] = out[j], out[j-1]
			}
		}
	} else {
		sort.Slice(out, func(i, j int) bool {
			return out[i].Node < out[j].Node
		})
	}
	return out
}

// As in finishReplicationResult, paired timestamps can share an allocation
// while remaining independently writable. Sparse pairs need only one slot.
func cloneReplicationTimePair(a, b *time.Time) (*time.Time, *time.Time) {
	if a == nil || b == nil {
		return cloneTimePtr(a), cloneTimePtr(b)
	}
	pair := &[2]time.Time{*a, *b}
	return &pair[0], &pair[1]
}

func cloneReplicationResult(result ReplicationResult) ReplicationResult {
	out := result
	out.StartedAt, out.FinishedAt = cloneReplicationTimePair(result.StartedAt, result.FinishedAt)
	if result.Quorum != nil {
		quorum := *result.Quorum
		out.Quorum = &quorum
	}
	if result.Queue != nil {
		stats := cloneReplicationQueueStats(*result.Queue)
		out.Queue = &stats
	}
	if result.DeadLetters != nil {
		out.DeadLetters = cloneReplicationDeadLetters(result.DeadLetters)
	}
	if result.CircuitBreakers != nil {
		out.CircuitBreakers = cloneReplicationCircuitBreakers(result.CircuitBreakers)
	}
	if result.Targets != nil {
		out.Targets = cloneReplicationTargets(result.Targets)
	}
	return out
}

func cloneReplicationDeadLetters(deadLetters []ReplicationDeadLetter) []ReplicationDeadLetter {
	if deadLetters == nil {
		return nil
	}
	out := make([]ReplicationDeadLetter, len(deadLetters))
	for idx, deadLetter := range deadLetters {
		out[idx] = deadLetter
		out[idx].FailedAt = cloneTimePtr(deadLetter.FailedAt)
		if deadLetter.Targets != nil {
			out[idx].Targets = cloneReplicationTargets(deadLetter.Targets)
		}
	}
	return out
}

func cloneReplicationCircuitBreakers(breakers []ReplicationCircuitBreakerTarget) []ReplicationCircuitBreakerTarget {
	if breakers == nil {
		return nil
	}
	out := make([]ReplicationCircuitBreakerTarget, len(breakers))
	for idx, breaker := range breakers {
		out[idx] = breaker
		out[idx].OpenedAt, out[idx].OpenUntil = cloneReplicationTimePair(breaker.OpenedAt, breaker.OpenUntil)
		out[idx].LastFailureAt, out[idx].LastSuccessAt = cloneReplicationTimePair(breaker.LastFailureAt, breaker.LastSuccessAt)
	}
	return out
}

func cloneReplicationTargets(targets []ReplicationTargetResult) []ReplicationTargetResult {
	return cloneReplicationTargetsInto(nil, targets)
}

func cloneReplicationTargetsInto(out, targets []ReplicationTargetResult) []ReplicationTargetResult {
	if targets == nil {
		return nil
	}
	if len(targets) == 0 {
		return make([]ReplicationTargetResult, 0)
	}
	if len(out) != len(targets) || cap(out) != len(targets) {
		out = make([]ReplicationTargetResult, len(targets))
	}
	for idx, target := range targets {
		circuitOpenUntil := out[idx].CircuitOpenUntil
		out[idx] = target
		if target.CircuitOpenUntil != nil {
			if circuitOpenUntil == nil {
				circuitOpenUntil = new(time.Time)
			}
			*circuitOpenUntil = *target.CircuitOpenUntil
			out[idx].CircuitOpenUntil = circuitOpenUntil
		}
	}
	return out
}

func cloneReplicationQueueStats(stats ReplicationQueueStats) ReplicationQueueStats {
	out := stats
	out.OldestQueuedAt = cloneTimePtr(stats.OldestQueuedAt)
	out.InFlightStartedAt = cloneTimePtr(stats.InFlightStartedAt)
	out.LastRetryAt = cloneTimePtr(stats.LastRetryAt)
	if stats.OldestQueuedTargets != nil {
		out.OldestQueuedTargets = append([]string(nil), stats.OldestQueuedTargets...)
	}
	if stats.DroppedByTarget != nil {
		out.DroppedByTarget = make(map[string]uint64, len(stats.DroppedByTarget))
		for target, count := range stats.DroppedByTarget {
			out.DroppedByTarget[target] = count
		}
	}
	if stats.FailuresByTarget != nil {
		out.FailuresByTarget = make(map[string]uint64, len(stats.FailuresByTarget))
		for target, count := range stats.FailuresByTarget {
			out.FailuresByTarget[target] = count
		}
	}
	if stats.LastAcknowledgedSequenceByTarget != nil {
		out.LastAcknowledgedSequenceByTarget = make(map[string]uint64, len(stats.LastAcknowledgedSequenceByTarget))
		for target, sequence := range stats.LastAcknowledgedSequenceByTarget {
			out.LastAcknowledgedSequenceByTarget[target] = sequence
		}
	}
	if stats.ReplicationLagByTarget != nil {
		out.ReplicationLagByTarget = make(map[string]uint64, len(stats.ReplicationLagByTarget))
		for target, lag := range stats.ReplicationLagByTarget {
			out.ReplicationLagByTarget[target] = lag
		}
	}
	if stats.VectorClock != nil {
		out.VectorClock = make(map[string]uint64, len(stats.VectorClock))
		for node, sequence := range stats.VectorClock {
			out.VectorClock[node] = sequence
		}
	}
	return out
}
