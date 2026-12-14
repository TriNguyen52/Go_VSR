package campaign

import (
	"errors"
	"fmt"
	"slices"

	"github.com/TriNguyen52/Go_VSR/internal/sim"
	"github.com/TriNguyen52/Go_VSR/internal/vsr"
)

// PermanentFault specifies how a replica outside the healthy quorum is impaired.
type PermanentFault string

// Permanent faults apply to replicas outside the healthy quorum.
const (
	Stopped     PermanentFault = "stopped"
	Isolated    PermanentFault = "isolated"
	SendOnly    PermanentFault = "send-only"
	ReceiveOnly PermanentFault = "receive-only"

	noFault          PermanentFault = "none"
	probeRequestTime sim.Time       = 100
)

// ErrQuorumUnavailable means the requested case could not start after its fault prefix.
var ErrQuorumUnavailable = errors.New("quorum case ineligible")

// QuorumConfig defines the healthy members and their progress deadlines.
type QuorumConfig struct {
	Healthy                             []int
	Fault                               PermanentFault
	Observe, RequestLimit, CatchUpLimit sim.Time
	Probe                               bool `json:",omitempty"`
}

// DefaultQuorum sets observation, request and catch-up deadlines in ticks.
func DefaultQuorum(healthy []int, fault PermanentFault) QuorumConfig {
	return QuorumConfig{Healthy: healthy, Fault: fault, Observe: 500, RequestLimit: 200, CatchUpLimit: 200}
}

// QuorumMatrix exercises each possible healthy quorum with each permanent fault.
func QuorumMatrix(membership vsr.Membership) []QuorumConfig {
	var cases []QuorumConfig
	healthy := make([]int, membership.Quorum())
	var enumerate func(index, next int)
	enumerate = func(index, next int) {
		if index == len(healthy) {
			for _, fault := range []PermanentFault{Stopped, Isolated, SendOnly, ReceiveOnly} {
				cases = append(cases, DefaultQuorum(slices.Clone(healthy), fault))
			}
			return
		}
		for id := next; id <= membership.Size()-(len(healthy)-index); id++ {
			healthy[index] = id
			enumerate(index+1, id+1)
		}
	}
	enumerate(0, 0)
	return cases
}

// StallProbe exercises the send-only regression or its fault-free control.
func StallProbe(seed uint64, baseline bool) Config {
	config := Default(seed)
	config.FaultUntil = 0
	quorum := DefaultQuorum([]int{0, 1}, SendOnly)
	quorum.Probe, quorum.RequestLimit = true, 70
	if baseline {
		quorum.Fault = noFault
	}
	config.Quorum = &quorum
	return config
}

func (q QuorumConfig) validate(config Config, membership vsr.Membership) error {
	if len(q.Healthy) != membership.Quorum() {
		return fmt.Errorf("expected %d healthy replicas, got %v", membership.Quorum(), q.Healthy)
	}
	for i, id := range q.Healthy {
		if !membership.Contains(id) || (i > 0 && id <= q.Healthy[i-1]) {
			return fmt.Errorf("invalid healthy replica IDs %v", q.Healthy)
		}
	}
	switch q.Fault {
	case Stopped, Isolated, SendOnly, ReceiveOnly:
	case noFault:
		if !q.Probe {
			return fmt.Errorf("fault-free control requires the stall probe")
		}
	default:
		return fmt.Errorf("unknown permanent fault %q", q.Fault)
	}
	if q.Observe <= 0 || q.Observe > config.MaxTime-config.FaultUntil || q.RequestLimit <= 0 || q.CatchUpLimit <= 0 {
		return fmt.Errorf("invalid quorum time limits")
	}
	if q.Probe && (config.FaultUntil != 0 || q.Observe <= probeRequestTime) {
		return fmt.Errorf("stall probe needs a zero-length fault prefix and an observation window beyond tick %d", probeRequestTime)
	}
	return nil
}

// QuorumResult records eligibility and progress after the fault prefix.
type QuorumResult struct {
	Attempted, Eligible                        bool
	Transition, ObservationEnd                 sim.Time
	StartedAtTransition, CompletedAtTransition int
	FreshCompleted, PendingRequest             int
	FirstFreshReply, LongestWait               sim.Time
	ViewsAtTransition                          []uint64
}

func (h *host) freezeQuorum() {
	config := h.config.Quorum
	q := h.quorum
	q.Attempted = true
	q.Transition = h.cluster.Runner.Now()
	q.ObservationEnd = q.Transition + config.Observe
	q.StartedAtTransition = h.progress.started
	q.CompletedAtTransition = h.progress.completed
	q.ViewsAtTransition = make([]uint64, len(h.cluster.Replicas))
	var outside []int
	for id, replica := range h.cluster.Replicas {
		q.ViewsAtTransition[id] = replica.State().View
		if slices.Contains(config.Healthy, id) {
			if h.cluster.Stopped[id] || replica.Recovering() {
				h.err = fmt.Errorf("%w: healthy replica %d is stopped or recovering", ErrQuorumUnavailable, id)
				return
			}
		} else {
			if h.cluster.Stopped[id] && config.Fault != Stopped {
				h.err = fmt.Errorf("%w: replica %d is already stopped and cannot exercise %s", ErrQuorumUnavailable, id, config.Fault)
				return
			}
			outside = append(outside, id)
		}
	}
	h.network.clearLinks()
	for _, id := range outside {
		if config.Fault == Stopped && !h.cluster.Stopped[id] {
			h.stop(id)
		}
		h.network.blockReplica(id, config.Fault.blockedLinks())
	}
	q.Eligible = true
	h.j.observe("quorum", q.Transition, struct {
		Healthy, Outside []int
		Fault            PermanentFault
		Blocked          [][]bool
		Stopped          []bool
		ObservationEnd   sim.Time
		Views            []uint64
	}{config.Healthy, outside, config.Fault, h.network.blocked, h.cluster.Stopped, q.ObservationEnd, q.ViewsAtTransition})
}

func (h *host) quorumWait() sim.Time {
	return h.cluster.Runner.Now() - max(h.progress.requestStarted, h.quorum.Transition)
}

func (h *host) quorumCanStart() bool {
	now := h.cluster.Runner.Now()
	if h.config.Quorum.Probe && now < probeRequestTime {
		return false
	}
	if !h.quorum.Eligible {
		return now < h.config.FaultUntil && h.progress.started < h.config.Operations
	}
	return now < h.quorum.ObservationEnd
}

func (h *host) recordQuorumReply() {
	q := h.quorum
	if q == nil || !q.Eligible {
		return
	}
	q.LongestWait = max(q.LongestWait, h.quorumWait())
	if h.progress.completed == q.StartedAtTransition+1 {
		q.FirstFreshReply = h.cluster.Runner.Now()
	}
}

func (h *host) quorumResult() *QuorumResult {
	q := h.quorum
	if q == nil || !q.Eligible {
		return q
	}
	q.FreshCompleted = max(0, h.progress.completed-q.StartedAtTransition)
	if h.cluster.Client.Pending() {
		q.PendingRequest = h.progress.started
		q.LongestWait = max(q.LongestWait, h.quorumWait())
	}
	return q
}

// Check deadlines after all events at the current tick have been delivered.
func (h *host) checkQuorumProgress() bool {
	q := h.quorum
	if !q.Eligible {
		return false
	}
	config := h.config.Quorum
	now := h.cluster.Runner.Now()
	if h.cluster.Client.Pending() && h.quorumWait() >= config.RequestLimit {
		h.err = fmt.Errorf("liveness deadline: request=%d pending=%d limit=%d starting-views=%v", h.progress.started, h.quorumWait(), config.RequestLimit, q.ViewsAtTransition)
		return false
	}
	if now < q.ObservationEnd {
		return false
	}
	applied := make([]uint64, len(config.Healthy))
	caughtUp := true
	for index, id := range config.Healthy {
		applied[index] = h.cluster.Replicas[id].State().Applied
		caughtUp = caughtUp && applied[index] >= uint64(h.progress.completed)
	}
	if !h.cluster.Client.Pending() && caughtUp {
		if h.progress.completed > q.StartedAtTransition {
			return true
		}
		h.err = fmt.Errorf("liveness window ended without completing a fresh request")
		return false
	}
	if now-q.ObservationEnd >= config.CatchUpLimit {
		h.err = fmt.Errorf("catch-up deadline: completed=%d applied=%v pending=%t", h.progress.completed, applied, h.cluster.Client.Pending())
	}
	return false
}
