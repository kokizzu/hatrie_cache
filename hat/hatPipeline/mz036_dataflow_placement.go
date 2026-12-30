package hatPipeline

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"strings"
)

const (
	// DefaultDataflowPlacementMaxOperators bounds one placement request when
	// DataflowPlacementOptions.MaxOperators is zero.
	DefaultDataflowPlacementMaxOperators = 4096
	// DefaultDataflowPlacementMaxWorkers bounds one placement request when
	// DataflowPlacementOptions.MaxWorkers is zero.
	DefaultDataflowPlacementMaxWorkers = 256
	// DefaultDataflowPlacementMaxAssignments bounds the returned plan when
	// DataflowPlacementOptions.MaxAssignments is zero.
	DefaultDataflowPlacementMaxAssignments = 1 << 20

	maxDataflowPlacementOperators   = 1 << 20
	maxDataflowPlacementWorkers     = 1 << 16
	maxDataflowPlacementAssignments = 1 << 24
	maxDataflowPlacementIDSize      = 256
	maxDataflowPlacementDomainSize  = 256
)

var (
	// ErrDataflowPlacementInvalid reports malformed placement metadata or
	// invalid bounds.
	ErrDataflowPlacementInvalid = errors.New("hatPipeline: invalid dataflow placement input")
	// ErrDataflowPlacementUnsatisfied reports a valid request that cannot fit
	// the available worker capacity and failure-domain constraints.
	ErrDataflowPlacementUnsatisfied = errors.New("hatPipeline: dataflow placement constraints are unsatisfied")
)

// DataflowPlacementWorker describes one worker that may host operator
// replicas. Capacity is the total number of replicas the worker may receive;
// zero selects a capacity of one.
type DataflowPlacementWorker struct {
	ID            string
	FailureDomain string
	Capacity      int
}

// DataflowPlacementOperator describes the replica and failure-domain
// requirements for one dataflow operator. An empty AllowedFailureDomains list
// permits every worker domain.
type DataflowPlacementOperator struct {
	ID                    string
	Replicas              int
	MinFailureDomains     int
	AllowedFailureDomains []string
}

// DataflowPlacementOptions bounds a placement request. Zero values select the
// documented defaults. The planner is deterministic and does not move running
// operators; callers decide when and how to apply the returned plan.
type DataflowPlacementOptions struct {
	MaxOperators   int
	MaxWorkers     int
	MaxAssignments int
}

// DataflowPlacementAssignment places one replica on one worker.
type DataflowPlacementAssignment struct {
	OperatorID    string
	Replica       int
	WorkerID      string
	FailureDomain string
}

// DataflowPlacementPlan is a deterministic detached placement plan. Entries
// are sorted by operator ID and then replica number.
type DataflowPlacementPlan struct {
	Assignments []DataflowPlacementAssignment
}

type normalizedDataflowPlacementWorker struct {
	DataflowPlacementWorker
	selectedFor int // One-based operator position, zero until first selected.
	load        int
}

type normalizedDataflowPlacementOperator struct {
	ID                string
	Replicas          int
	MinFailureDomains int
	allowed           map[string]struct{}
}

// PlanDataflowOperatorPlacement assigns every requested replica to a distinct
// worker for its operator, preferring unused failure domains until the
// operator's minimum is met and then preferring the least-loaded worker.
// Operator and worker input order is ignored. No worker is used twice for the
// same operator, and a worker's capacity is shared across all operators.
func PlanDataflowOperatorPlacement(
	operators []DataflowPlacementOperator,
	workers []DataflowPlacementWorker,
	options DataflowPlacementOptions,
) (DataflowPlacementPlan, error) {
	maxOperators, maxWorkers, maxAssignments, err := normalizeDataflowPlacementOptions(options)
	if err != nil {
		return DataflowPlacementPlan{}, err
	}
	if len(operators) == 0 || len(operators) > maxOperators || len(workers) == 0 || len(workers) > maxWorkers {
		return DataflowPlacementPlan{}, fmt.Errorf("%w: operator or worker count", ErrDataflowPlacementInvalid)
	}

	normalizedOperators, totalAssignments, err := normalizeDataflowPlacementOperators(operators, maxAssignments)
	if err != nil {
		return DataflowPlacementPlan{}, err
	}
	normalizedWorkers, err := normalizeDataflowPlacementWorkers(workers)
	if err != nil {
		return DataflowPlacementPlan{}, err
	}

	assignments := make([]DataflowPlacementAssignment, 0, totalAssignments)
	for i, operator := range normalizedOperators {
		position := i + 1
		// The first MinFailureDomains replicas must each use a new domain.
		// Only the earlier domains need recording for the last such choice.
		usedDomains := make(map[string]struct{}, min(operator.MinFailureDomains-1, len(normalizedWorkers)))
		for replica := 0; replica < operator.Replicas; replica++ {
			needNewDomain := replica < operator.MinFailureDomains
			workerIndex := chooseDataflowPlacementWorker(normalizedWorkers, operator, position, usedDomains, needNewDomain)
			if workerIndex < 0 {
				return DataflowPlacementPlan{}, fmt.Errorf("%w: operator %q replica %d", ErrDataflowPlacementUnsatisfied, operator.ID, replica)
			}

			worker := &normalizedWorkers[workerIndex]
			worker.selectedFor = position
			worker.load++
			if replica+1 < operator.MinFailureDomains {
				usedDomains[worker.FailureDomain] = struct{}{}
			}
			assignments = append(assignments, DataflowPlacementAssignment{
				OperatorID:    operator.ID,
				Replica:       replica,
				WorkerID:      worker.ID,
				FailureDomain: worker.FailureDomain,
			})
		}
	}

	return DataflowPlacementPlan{Assignments: assignments}, nil
}

func normalizeDataflowPlacementOptions(options DataflowPlacementOptions) (int, int, int, error) {
	maxOperators, err := normalizeDataflowPlacementLimit(options.MaxOperators, DefaultDataflowPlacementMaxOperators, maxDataflowPlacementOperators)
	if err != nil {
		return 0, 0, 0, fmt.Errorf("%w: max operators", ErrDataflowPlacementInvalid)
	}
	maxWorkers, err := normalizeDataflowPlacementLimit(options.MaxWorkers, DefaultDataflowPlacementMaxWorkers, maxDataflowPlacementWorkers)
	if err != nil {
		return 0, 0, 0, fmt.Errorf("%w: max workers", ErrDataflowPlacementInvalid)
	}
	maxAssignments, err := normalizeDataflowPlacementLimit(options.MaxAssignments, DefaultDataflowPlacementMaxAssignments, maxDataflowPlacementAssignments)
	if err != nil {
		return 0, 0, 0, fmt.Errorf("%w: max assignments", ErrDataflowPlacementInvalid)
	}
	return maxOperators, maxWorkers, maxAssignments, nil
}

func normalizeDataflowPlacementLimit(value, defaultValue, maximum int) (int, error) {
	if value == 0 {
		return defaultValue, nil
	}
	if value < 1 || value > maximum {
		return 0, errors.New("invalid placement limit")
	}
	return value, nil
}

func normalizeDataflowPlacementOperators(input []DataflowPlacementOperator, maxAssignments int) ([]normalizedDataflowPlacementOperator, int, error) {
	operators := make([]normalizedDataflowPlacementOperator, 0, len(input))
	seen := make(map[string]struct{}, len(input))
	totalAssignments := 0
	for i, inputOperator := range input {
		id := strings.TrimSpace(inputOperator.ID)
		if id == "" || len(id) > maxDataflowPlacementIDSize {
			return nil, 0, fmt.Errorf("%w: operator ID", ErrDataflowPlacementInvalid)
		}
		if _, exists := seen[id]; exists {
			return nil, 0, fmt.Errorf("%w: duplicate operator %q", ErrDataflowPlacementInvalid, id)
		}
		seen[id] = struct{}{}

		replicas := inputOperator.Replicas
		if replicas == 0 {
			replicas = 1
		}
		minDomains := inputOperator.MinFailureDomains
		if minDomains == 0 {
			minDomains = 1
		}
		if replicas < 1 || minDomains < 1 || minDomains > replicas {
			return nil, 0, fmt.Errorf("%w: operator %q replica or domain requirement", ErrDataflowPlacementInvalid, id)
		}
		if replicas > maxAssignments-totalAssignments {
			return nil, 0, fmt.Errorf("%w: assignment count", ErrDataflowPlacementInvalid)
		}

		var allowed map[string]struct{}
		domains := inputOperator.AllowedFailureDomains
		// Before sorting, operators follow input order. Equal lists can
		// share the preceding validated map, which placement only reads.
		if len(domains) > 0 && i > 0 && slices.Equal(domains, input[i-1].AllowedFailureDomains) {
			allowed = operators[i-1].allowed
		} else {
			var err error
			allowed, err = normalizeDataflowPlacementDomains(domains)
			if err != nil {
				return nil, 0, fmt.Errorf("%w: operator %q allowed domains", ErrDataflowPlacementInvalid, id)
			}
		}
		operators = append(operators, normalizedDataflowPlacementOperator{
			ID:                id,
			Replicas:          replicas,
			MinFailureDomains: minDomains,
			allowed:           allowed,
		})
		totalAssignments += replicas
	}
	slices.SortFunc(operators, func(a, b normalizedDataflowPlacementOperator) int {
		return cmp.Compare(a.ID, b.ID)
	})
	return operators, totalAssignments, nil
}

func normalizeDataflowPlacementWorkers(input []DataflowPlacementWorker) ([]normalizedDataflowPlacementWorker, error) {
	workers := make([]normalizedDataflowPlacementWorker, 0, len(input))
	seen := make(map[string]struct{}, len(input))
	for _, inputWorker := range input {
		id := strings.TrimSpace(inputWorker.ID)
		domain := strings.TrimSpace(inputWorker.FailureDomain)
		if id == "" || len(id) > maxDataflowPlacementIDSize || domain == "" || len(domain) > maxDataflowPlacementDomainSize {
			return nil, fmt.Errorf("%w: worker ID or failure domain", ErrDataflowPlacementInvalid)
		}
		if _, exists := seen[id]; exists {
			return nil, fmt.Errorf("%w: duplicate worker %q", ErrDataflowPlacementInvalid, id)
		}
		seen[id] = struct{}{}
		capacity := inputWorker.Capacity
		if capacity == 0 {
			capacity = 1
		}
		if capacity < 1 {
			return nil, fmt.Errorf("%w: worker %q capacity", ErrDataflowPlacementInvalid, id)
		}
		workers = append(workers, normalizedDataflowPlacementWorker{
			DataflowPlacementWorker: DataflowPlacementWorker{ID: id, FailureDomain: domain, Capacity: capacity},
		})
	}
	// Selection scans every eligible worker and breaks load ties by unique ID.
	// Input order therefore cannot affect the chosen worker.
	return workers, nil
}

func normalizeDataflowPlacementDomains(input []string) (map[string]struct{}, error) {
	if len(input) == 0 {
		return nil, nil
	}
	domains := make(map[string]struct{}, len(input))
	for _, inputDomain := range input {
		domain := strings.TrimSpace(inputDomain)
		if domain == "" || len(domain) > maxDataflowPlacementDomainSize {
			return nil, errors.New("invalid failure domain")
		}
		domains[domain] = struct{}{}
	}
	return domains, nil
}

func chooseDataflowPlacementWorker(
	workers []normalizedDataflowPlacementWorker,
	operator normalizedDataflowPlacementOperator,
	position int,
	usedDomains map[string]struct{},
	needNewDomain bool,
) int {
	best := -1
	for index := range workers {
		worker := workers[index]
		if worker.load == worker.Capacity || worker.selectedFor == position {
			continue
		}
		if len(operator.allowed) > 0 {
			if _, allowed := operator.allowed[worker.FailureDomain]; !allowed {
				continue
			}
		}
		if needNewDomain {
			if _, used := usedDomains[worker.FailureDomain]; used {
				continue
			}
		}
		if best < 0 || dataflowPlacementWorkerLess(worker, workers[best]) {
			best = index
		}
	}
	return best
}

func dataflowPlacementWorkerLess(candidate, current normalizedDataflowPlacementWorker) bool {
	if candidate.load != current.load {
		return candidate.load < current.load
	}
	if candidate.ID != current.ID {
		return candidate.ID < current.ID
	}
	return candidate.FailureDomain < current.FailureDomain
}
