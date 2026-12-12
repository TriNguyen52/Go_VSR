package campaign

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strconv"

	"go-vsr/internal/checker"
	"go-vsr/internal/client"
	"go-vsr/internal/kv"
	"go-vsr/internal/sim"
	"go-vsr/internal/vsr"
)

type host struct {
	membership                         vsr.Membership
	journalDir                         string
	runner                             sim.Runner
	replicas                           []*vsr.Replica
	client                             client.Client
	checker                            checker.Checker
	j                                  journal
	config                             Config
	workload, network, crashes, nonces stream
	stopped                            []bool
	incarnation                        []uint64
	retryIncarnation                   []uint64
	retry, clocks                      []sim.TimerToken
	callbacks                          []vsr.Message
	blocked                            [][]bool
	healed                             bool
	started, completed, events         int
	lastCompletion, requestStarted     sim.Time
	quorum                             *QuorumResult
	usedNonces                         map[uint64]bool
	err                                error
}

func endpoint(id int) sim.Endpoint { return sim.Endpoint(strconv.Itoa(id)) }

func execute(config Config, build Build, expected *Trace) (*Trace, error) {
	if config.Operations < 1 || config.Operations > 100000 || config.FaultUntil < 0 || config.MaxTime <= config.FaultUntil || config.MaxEvents < 1 {
		return nil, fmt.Errorf("invalid campaign limits")
	}
	membership, err := config.membership()
	if err != nil {
		return nil, err
	}
	size := membership.Size()
	if config.Quorum != nil {
		if err := config.Quorum.validate(config, membership); err != nil {
			return nil, err
		}
	}
	trace := &Trace{Header: Header{Version: Version, Build: build, Config: config, Initial: initialState(membership)}}
	var journalDir string
	if config.Durable {
		journalDir, err = os.MkdirTemp("", "vsr-campaign-")
		if err != nil {
			return nil, err
		}
		defer os.RemoveAll(journalDir)
	}
	h, err := newHost(config, membership, journalDir, journal{trace: trace, expected: expected})
	if err != nil {
		return nil, err
	}
	defer h.close()
	// Control events share the same deterministic queue as protocol boundaries.
	h.runner.Register("faults", func(e sim.Event) {
		h.j.observe("boundary", e.Time, e)
		if h.j.err != nil {
			return
		}
		if e.Time >= config.FaultUntil {
			if h.quorum == nil {
				h.heal()
			} else {
				h.freezeQuorum()
			}
			return
		}
		h.fault()
		h.runner.Arm("faults", "control", min(sim.Time(20), config.FaultUntil-e.Time))
	})
	h.runner.Arm("faults", "control", min(sim.Time(20), config.FaultUntil))
	func() {
		// Preserve a diagnostic journal even when a core invariant panics.
		defer func() {
			if failure := recover(); failure != nil {
				h.err = fmt.Errorf("panic: %v", failure)
			}
		}()
		for h.err == nil && h.j.err == nil {
			if h.quorum == nil && h.shouldStart() {
				h.start()
			}
			next, queued := h.runner.NextTime()
			if (h.healed && h.converged()) || (h.quorum != nil && next > h.runner.Now() && h.checkQuorumProgress()) {
				trace.Result.Complete = true
				break
			}
			if h.err != nil {
				break
			}
			timeExhausted := h.runner.Now() >= config.MaxTime
			if h.quorum != nil {
				timeExhausted = next > config.MaxTime
			}
			if !queued || h.events >= config.MaxEvents || timeExhausted {
				h.err = fmt.Errorf("incomplete campaign: phase=%s started=%d completed=%d events=%d time=%d", h.phase(), h.started, h.completed, h.events, h.runner.Now())
				break
			}
			if h.quorum != nil && h.shouldStart() {
				h.start()
			}
			if h.err != nil || h.j.err != nil {
				break
			}
			h.runner.Run(1)
			h.events++
		}
	}()
	trace.Result.Started, trace.Result.Completed, trace.Result.Events = h.started, h.completed, h.events
	trace.Result.Time, trace.Result.TraceSHA256 = h.runner.Now(), h.runner.Digest()
	trace.Result.Quorum = h.quorum
	if h.quorum != nil && h.quorum.Eligible {
		h.quorum.FreshCompleted = max(0, h.completed-h.quorum.StartedAtTransition)
		if h.client.Pending() {
			h.quorum.PendingRequest = h.started
			h.quorum.LongestWait = max(h.quorum.LongestWait, h.quorumWait())
		}
	}
	trace.Result.States = make([]vsr.Counters, size)
	trace.Result.Snapshots = make([][]kv.Entry, size)
	for id, r := range h.replicas {
		trace.Result.States[id], trace.Result.Snapshots[id] = r.State(), r.Snapshot()
	}
	if h.j.err != nil {
		h.err = h.j.err
	}
	if h.err != nil {
		h.err = fmt.Errorf("phase=%s time=%d events=%d: %w", h.phase(), h.runner.Now(), h.events, h.err)
		trace.Failure = h.err.Error()
	}
	if expected != nil && h.j.err == nil && (h.j.position != len(expected.Entries) || !reflect.DeepEqual(trace.Result, expected.Result) || trace.Failure != expected.Failure) {
		h.err = fmt.Errorf("replay divergence at final result or journal length")
	}
	return trace, h.err
}

func newHost(config Config, membership vsr.Membership, journalDir string, journal journal) (*host, error) {
	size, endpoints := membership.Size(), membership.Size()+1
	h := &host{journalDir: journalDir, config: config, membership: membership, client: client.New(membership), checker: checker.New(membership),
		replicas: make([]*vsr.Replica, size), stopped: make([]bool, size), incarnation: make([]uint64, size),
		retryIncarnation: make([]uint64, endpoints), retry: make([]sim.TimerToken, endpoints),
		clocks: make([]sim.TimerToken, size), callbacks: make([]vsr.Message, endpoints),
		blocked: make([][]bool, endpoints), usedNonces: make(map[uint64]bool),
		workload: stream(config.Seeds.Workload), network: stream(config.Seeds.Network),
		crashes: stream(config.Seeds.Crashes), nonces: stream(config.Seeds.Nonces),
		j: journal}
	if config.Quorum != nil {
		h.quorum = &QuorumResult{}
	}
	for id := range endpoints {
		h.blocked[id] = make([]bool, endpoints)
		if h.membership.Contains(id) {
			if config.Durable {
				replica, err := vsr.CreateReplica(h.journalPath(id), membership, id)
				if err != nil {
					h.close()
					return nil, err
				}
				h.replicas[id] = replica
			} else {
				h.replicas[id] = vsr.NewReplica(membership, id)
			}
		}
		h.runner.Register(endpoint(id), func(e sim.Event) { h.deliver(id, e) })
		if h.membership.Contains(id) {
			h.clocks[id] = h.runner.Arm(endpoint(id), "clock", clockInterval)
		}
	}
	return h, nil
}

func (h *host) close() {
	for _, replica := range h.replicas {
		if replica != nil {
			replica.Close()
		}
	}
}

func (h *host) phase() string {
	if h.quorum != nil && h.quorum.Attempted {
		return "quorum"
	}
	if h.healed {
		return "healing"
	}
	return "faults"
}

func (h *host) shouldStart() bool {
	if h.client.Pending() {
		return false
	}
	if h.quorum == nil {
		return h.started < h.config.Operations
	}
	if h.config.Quorum.Probe && h.runner.Now() < probeRequestTime {
		return false
	}
	if !h.quorum.Eligible {
		return h.runner.Now() < h.config.FaultUntil && h.started < h.config.Operations
	}
	return h.runner.Now() < h.quorum.ObservationEnd
}

func (h *host) start() {
	var command kv.Command
	h.j.decide("workload", h.runner.Now(), &command, func() {
		if h.config.Quorum != nil && h.config.Quorum.Probe && h.started == 0 {
			command = kv.Command{Op: kv.Add, Key: "x", Value: 1}
			return
		}
		command = kv.Command{Op: kv.Operation(1 + h.workload.next()%3), Key: []string{"x", "y", "z"}[h.workload.next()%3], Value: int64(h.workload.next()%11) - 5}
	})
	if h.j.err != nil {
		return
	}
	if command.Op < kv.Put || command.Op > kv.Get {
		h.err = fmt.Errorf("invalid workload command")
		return
	}
	out, err := h.client.Start(command)
	if err != nil {
		h.err = err
		return
	}
	h.started++
	h.requestStarted = h.runner.Now()
	h.effects(h.membership.Client(), out)
}

func (h *host) deliver(id int, e sim.Event) {
	h.j.observe("boundary", e.Time, e)
	if h.j.err != nil || h.err != nil {
		return
	}
	if h.membership.Contains(id) && h.stopped[id] && (h.quorum == nil || e.Kind != sim.Message) {
		return
	}
	if e.Kind == sim.Timeout && e.Timer.Name == "clock" {
		if e.Timer != h.clocks[id] {
			return
		}
		out, err := h.replicas[id].Tick()
		h.err = err
		h.effects(id, out)
		h.clocks[id] = h.runner.Arm(endpoint(id), "clock", clockInterval)
	} else {
		var m vsr.Message
		if e.Kind == sim.Timeout {
			if h.membership.Contains(id) && h.retryIncarnation[id] != h.incarnation[id] {
				return
			}
			m = h.callbacks[id]
		} else if err := json.Unmarshal(e.Payload, &m); err != nil {
			h.err = err
			return
		} else if h.quorum != nil && h.quorum.Eligible && h.blocked[m.From][m.To] {
			// The permanent partition also drops pre-transition packets still in flight.
			h.j.observe("blocked-delivery", e.Time, m)
			return
		}
		if h.membership.Contains(id) && h.stopped[id] {
			return
		}
		if id == h.membership.Client() {
			pending := h.client.Pending()
			h.effects(id, h.client.Step(m))
			if pending && !h.client.Pending() {
				h.err = h.checker.CheckReply(h.client.Response())
				if h.err != nil {
					return
				}
				h.completed++
				h.lastCompletion = h.runner.Now()
				if h.quorum != nil && h.quorum.Eligible {
					h.quorum.LongestWait = max(h.quorum.LongestWait, h.quorumWait())
					if h.completed == h.quorum.StartedAtTransition+1 {
						h.quorum.FirstFreshReply = h.runner.Now()
					}
				}
			}
		} else {
			out, err := h.replicas[id].Process(m)
			h.err = err
			h.effects(id, out)
		}
	}
	h.check()
}

func (h *host) effects(owner int, effects []vsr.Effect) {
	for _, effect := range effects {
		if h.err != nil || h.j.err != nil {
			return
		}
		h.j.observe("effect", h.runner.Now(), effect)
		switch effect.Kind {
		case vsr.SendEffect:
			m := effect.Message
			var delays []sim.Time
			blocked := h.blocked[m.From][m.To]
			reliable := h.healed || h.quorum != nil && h.quorum.Eligible
			h.j.decide("network", h.runner.Now(), &delays, func() {
				if blocked || !reliable && h.network.next()%5 == 0 {
					return
				}
				delays = []sim.Time{healedDelay}
				if !reliable {
					delays[0] += sim.Time(h.network.next() % 12)
					if h.network.next()%5 == 0 {
						delays = append(delays, 1+sim.Time(h.network.next()%12))
					}
				}
			})
			if h.j.err != nil {
				return
			}
			if len(delays) > 2 || blocked && len(delays) != 0 ||
				reliable && !blocked && (len(delays) != 1 || delays[0] != healedDelay) {
				h.err = fmt.Errorf("invalid network decision")
				return
			}
			data, err := json.Marshal(m)
			if err != nil {
				h.err = err
				return
			}
			for _, delay := range delays {
				if delay < 1 || delay > 13 {
					h.err = fmt.Errorf("invalid network delay")
					return
				}
				h.runner.Send(endpoint(m.From), endpoint(m.To), data, delay)
			}
		case vsr.ArmEffect:
			delay := replicaRetry
			if owner == h.membership.Client() {
				delay = clientRetry
			} else {
				h.retryIncarnation[owner] = h.incarnation[owner]
			}
			h.callbacks[owner] = effect.Message
			h.retry[owner] = h.runner.Arm(endpoint(owner), "retry", delay)
		case vsr.CancelEffect:
			h.runner.Cancel(endpoint(owner), h.retry[owner])
		case vsr.ObserveEffect:
			h.err = h.checker.Observe(effect.Observation)
		default:
			h.err = fmt.Errorf("unknown effect %q", effect.Kind)
		}
	}
}

type faultChoice struct {
	Action  string
	Replica int
}

func (h *host) unavailable() (count, first int) {
	first = -1
	for id, r := range h.replicas {
		if h.stopped[id] || r.Recovering() {
			if count == 0 {
				first = id
			}
			count++
		}
	}
	return count, first
}

func (h *host) fault() {
	var choice faultChoice
	h.j.decide("fault", h.runner.Now(), &choice, func() {
		count, id := h.unavailable()
		if count > 0 && (count >= h.membership.Quorum()-1 || h.crashes.next()%2 == 0) {
			choice = faultChoice{"wait", id}
			if h.stopped[id] {
				choice.Action = "restart"
			}
			return
		}
		action := []string{"crash", "isolate", "connect"}[h.crashes.next()%3]
		replica := int(h.crashes.next() % uint64(h.membership.Size()))
		if h.stopped[replica] || h.replicas[replica].Recovering() {
			action = "connect"
		}
		choice = faultChoice{action, replica}
	})
	if h.j.err != nil {
		return
	}
	if !h.membership.Contains(choice.Replica) {
		h.err = fmt.Errorf("invalid fault replica")
		return
	}
	id := choice.Replica
	switch choice.Action {
	case "wait":
		if _, first := h.unavailable(); first != id || h.stopped[id] {
			h.err = fmt.Errorf("invalid recovery wait")
		}
	case "restart":
		h.restart(id)
	case "crash":
		if count, _ := h.unavailable(); count >= h.membership.Quorum()-1 || h.stopped[id] || h.replicas[id].Recovering() {
			h.err = fmt.Errorf("failure budget exceeded")
			return
		}
		h.stop(id)
	case "isolate":
		h.clearLinks()
		h.blockReplica(id, true, true)
	case "connect":
		h.clearLinks()
	default:
		h.err = fmt.Errorf("invalid fault action %q", choice.Action)
	}
	h.check()
}

func (h *host) clearLinks() {
	for _, links := range h.blocked {
		clear(links)
	}
}

func (h *host) blockReplica(id int, incoming, outgoing bool) {
	for peer := range h.blocked {
		if peer != id {
			h.blocked[peer][id] = h.blocked[peer][id] || incoming
			h.blocked[id][peer] = h.blocked[id][peer] || outgoing
		}
	}
}

func (h *host) journalPath(id int) string {
	return filepath.Join(h.journalDir, fmt.Sprintf("replica-%d.wal", id))
}

func (h *host) stop(id int) {
	if err := h.replicas[id].Close(); err != nil {
		h.err = err
	}
	h.stopped[id] = true
	h.incarnation[id]++
	h.runner.Cancel(endpoint(id), h.retry[id])
	h.runner.Cancel(endpoint(id), h.clocks[id])
}

func (h *host) restart(id int) {
	if !h.stopped[id] {
		h.err = fmt.Errorf("restart of running replica")
		return
	}
	var out []vsr.Effect
	if h.config.Durable {
		replica, effects, err := vsr.OpenReplica(h.journalPath(id), h.membership, id)
		if err != nil {
			h.err = err
			return
		}
		h.replicas[id], out = replica, effects
	} else {
		var nonce uint64
		h.j.decide("nonce", h.runner.Now(), &nonce, func() {
			for nonce == 0 {
				nonce = h.nonces.next()
			}
		})
		if h.j.err != nil {
			return
		}
		if nonce == 0 || h.usedNonces[nonce] {
			h.err = fmt.Errorf("zero or reused recovery nonce")
			return
		}
		h.usedNonces[nonce] = true
		h.replicas[id], out = vsr.NewRecoveringReplica(h.membership, id, nonce)
	}
	h.checker.Restart(id)
	h.stopped[id] = false
	h.clocks[id] = h.runner.Arm(endpoint(id), "clock", clockInterval)
	h.effects(id, out)
}

func (h *host) heal() {
	h.healed = true
	h.clearLinks()
	h.j.observe("heal", h.runner.Now(), "bounded delay=1; restart stopped replicas")
	for id := range h.replicas {
		if h.stopped[id] {
			h.restart(id)
		}
	}
}

func (h *host) check() {
	for a, r := range h.replicas {
		s := r.State()
		if s.Applied > s.Commit || s.Commit > s.Op {
			h.err = fmt.Errorf("invalid counters r%d", a)
			return
		}
		for b := a + 1; b < len(h.replicas); b++ {
			if s.Applied == h.replicas[b].State().Applied && !reflect.DeepEqual(r.Snapshot(), h.replicas[b].Snapshot()) {
				h.err = fmt.Errorf("state disagreement at equal applied positions r%d/r%d", a, b)
				return
			}
		}
	}
}

func (h *host) converged() bool {
	if h.client.Pending() || h.completed != h.config.Operations {
		return false
	}
	// All packets sent before healing or the last response have arrived. Clocks
	// remain armed forever; draining means quiescent work, not an empty heap.
	if h.runner.Now() < max(h.config.FaultUntil, h.lastCompletion)+14 {
		return false
	}
	for id, r := range h.replicas {
		if h.stopped[id] || r.Recovering() || r.ChangingView() || r.State().Applied != uint64(h.config.Operations) || r.State().View != h.replicas[0].State().View {
			return false
		}
	}
	return true
}
