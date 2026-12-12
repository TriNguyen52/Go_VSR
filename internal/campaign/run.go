package campaign

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"

	"go-vsr/internal/kv"
	"go-vsr/internal/sim"
	"go-vsr/internal/vsr"
	"go-vsr/internal/vsrsim"
)

type host struct {
	*vsrsim.Cluster
	membership                         vsr.Membership
	journalDir                         string
	j                                  journal
	config                             Config
	workload, network, crashes, nonces stream
	blocked                            [][]bool
	healed                             bool
	started, completed, events         int
	lastCompletion, requestStarted     sim.Time
	quorum                             *QuorumResult
	usedNonces                         map[uint64]bool
	err                                error
}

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
	h.Runner.Register("faults", func(e sim.Event) {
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
		h.Runner.Arm("faults", "control", min(sim.Time(20), config.FaultUntil-e.Time))
	})
	h.Runner.Arm("faults", "control", min(sim.Time(20), config.FaultUntil))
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
			next, queued := h.Runner.NextTime()
			if (h.healed && h.converged()) || (h.quorum != nil && next > h.Runner.Now() && h.checkQuorumProgress()) {
				trace.Result.Complete = true
				break
			}
			if h.err != nil {
				break
			}
			timeExhausted := h.Runner.Now() >= config.MaxTime
			if h.quorum != nil {
				timeExhausted = next > config.MaxTime
			}
			if !queued || h.events >= config.MaxEvents || timeExhausted {
				h.err = fmt.Errorf("incomplete campaign: phase=%s started=%d completed=%d events=%d time=%d", h.phase(), h.started, h.completed, h.events, h.Runner.Now())
				break
			}
			if h.quorum != nil && h.shouldStart() {
				h.start()
			}
			if h.err != nil || h.j.err != nil {
				break
			}
			h.Runner.Run(1)
			h.events++
		}
	}()
	trace.Result.Started, trace.Result.Completed, trace.Result.Events = h.started, h.completed, h.events
	trace.Result.Time, trace.Result.TraceSHA256 = h.Runner.Now(), h.Runner.Digest()
	trace.Result.Quorum = h.quorum
	if h.quorum != nil && h.quorum.Eligible {
		h.quorum.FreshCompleted = max(0, h.completed-h.quorum.StartedAtTransition)
		if h.Client.Pending() {
			h.quorum.PendingRequest = h.started
			h.quorum.LongestWait = max(h.quorum.LongestWait, h.quorumWait())
		}
	}
	trace.Result.States = make([]vsr.Counters, size)
	trace.Result.Snapshots = make([][]kv.Entry, size)
	for id, r := range h.Replicas {
		trace.Result.States[id], trace.Result.Snapshots[id] = r.State(), r.Snapshot()
	}
	if h.j.err != nil {
		h.err = h.j.err
	}
	if h.err != nil {
		h.err = fmt.Errorf("phase=%s time=%d events=%d: %w", h.phase(), h.Runner.Now(), h.events, h.err)
		trace.Failure = h.err.Error()
	}
	if expected != nil && h.j.err == nil && (h.j.position != len(expected.Entries) || !reflect.DeepEqual(trace.Result, expected.Result) || trace.Failure != expected.Failure) {
		h.err = fmt.Errorf("replay divergence at final result or journal length")
	}
	return trace, h.err
}

func newHost(config Config, membership vsr.Membership, journalDir string, journal journal) (*host, error) {
	endpoints := membership.Client() + 1
	h := &host{journalDir: journalDir, config: config, membership: membership,
		blocked: make([][]bool, endpoints), usedNonces: make(map[uint64]bool),
		workload: stream(config.Seeds.Workload), network: stream(config.Seeds.Network),
		crashes: stream(config.Seeds.Crashes), nonces: stream(config.Seeds.Nonces),
		j: journal}
	if config.Quorum != nil {
		h.quorum = &QuorumResult{}
	}
	h.Cluster = vsrsim.NewCluster(membership, h.deliver)
	for id := range h.blocked {
		h.blocked[id] = make([]bool, endpoints)
	}
	if config.Durable {
		for id := range h.Replicas {
			replica, err := vsr.CreateReplica(h.journalPath(id), membership, id)
			if err != nil {
				h.close()
				return nil, err
			}
			h.Replicas[id] = replica
		}
	}
	h.StartClocks()
	return h, nil
}

func (h *host) close() {
	for _, replica := range h.Replicas {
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
	if h.Client.Pending() {
		return false
	}
	if h.quorum == nil {
		return h.started < h.config.Operations
	}
	if h.config.Quorum.Probe && h.Runner.Now() < probeRequestTime {
		return false
	}
	if !h.quorum.Eligible {
		return h.Runner.Now() < h.config.FaultUntil && h.started < h.config.Operations
	}
	return h.Runner.Now() < h.quorum.ObservationEnd
}

func (h *host) start() {
	var command kv.Command
	h.j.decide("workload", h.Runner.Now(), &command, func() {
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
	out, err := h.Client.Start(command)
	if err != nil {
		h.err = err
		return
	}
	h.started++
	h.requestStarted = h.Runner.Now()
	h.effects(h.membership.Client(), out)
}

func (h *host) deliver(id int, e sim.Event) {
	h.j.observe("boundary", e.Time, e)
	if h.j.err != nil || h.err != nil {
		return
	}
	if h.membership.Contains(id) && h.Stopped[id] && (h.quorum == nil || e.Kind != sim.Message) {
		return
	}
	pending := h.Client.Pending()
	_, out, err := h.Step(id, e, h.acceptDelivery)
	if err != nil {
		h.err = err
		return
	}
	h.effects(id, out)
	if e.Kind == sim.Timeout && e.Timer.Name == "clock" {
		h.ArmClock(id)
	}
	if h.err == nil && h.j.err == nil && pending && !h.Client.Pending() {
		h.err = h.Checker.CheckReply(h.Client.Response())
		if h.err != nil {
			return
		}
		h.completed++
		h.lastCompletion = h.Runner.Now()
		if h.quorum != nil && h.quorum.Eligible {
			h.quorum.LongestWait = max(h.quorum.LongestWait, h.quorumWait())
			if h.completed == h.quorum.StartedAtTransition+1 {
				h.quorum.FirstFreshReply = h.Runner.Now()
			}
		}
	}
	h.check()
}

func (h *host) acceptDelivery(m vsr.Message) bool {
	if h.quorum != nil && h.quorum.Eligible && h.blocked[m.From][m.To] {
		// The permanent partition also drops pre-transition packets still in flight.
		h.j.observe("blocked-delivery", h.Runner.Now(), m)
		return false
	}
	return true
}

func (h *host) effects(owner int, effects []vsr.Effect) {
	for _, effect := range effects {
		if h.err != nil || h.j.err != nil {
			return
		}
		h.j.observe("effect", h.Runner.Now(), effect)
		if h.j.err == nil {
			h.err = h.Apply(owner, effect, h.send)
		}
	}
}

func (h *host) send(m vsr.Message) error {
	var delays []sim.Time
	blocked := h.blocked[m.From][m.To]
	reliable := h.healed || h.quorum != nil && h.quorum.Eligible
	h.j.decide("network", h.Runner.Now(), &delays, func() {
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
		return h.j.err
	}
	if len(delays) > 2 || blocked && len(delays) != 0 ||
		reliable && !blocked && (len(delays) != 1 || delays[0] != healedDelay) {
		return fmt.Errorf("invalid network decision")
	}
	for _, delay := range delays {
		if delay < 1 || delay > 13 {
			return fmt.Errorf("invalid network delay")
		}
	}
	return h.Schedule(m, delays, nil)
}

type faultChoice struct {
	Action  string
	Replica int
}

func (h *host) unavailable() (count, first int) {
	first = -1
	for id, r := range h.Replicas {
		if h.Stopped[id] || r.Recovering() {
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
	h.j.decide("fault", h.Runner.Now(), &choice, func() {
		count, id := h.unavailable()
		if count > 0 && (count >= h.membership.Quorum()-1 || h.crashes.next()%2 == 0) {
			choice = faultChoice{"wait", id}
			if h.Stopped[id] {
				choice.Action = "restart"
			}
			return
		}
		action := []string{"crash", "isolate", "connect"}[h.crashes.next()%3]
		replica := int(h.crashes.next() % uint64(h.membership.Size()))
		if h.Stopped[replica] || h.Replicas[replica].Recovering() {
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
		if _, first := h.unavailable(); first != id || h.Stopped[id] {
			h.err = fmt.Errorf("invalid recovery wait")
		}
	case "restart":
		h.restart(id)
	case "crash":
		if count, _ := h.unavailable(); count >= h.membership.Quorum()-1 || h.Stopped[id] || h.Replicas[id].Recovering() {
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
	if err := h.Crash(id); err != nil {
		h.err = err
	}
}

func (h *host) restart(id int) {
	if !h.Stopped[id] {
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
		h.Replace(id, replica)
		out = effects
	} else {
		var nonce uint64
		h.j.decide("nonce", h.Runner.Now(), &nonce, func() {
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
		out = h.Restart(id, nonce)
	}
	h.effects(id, out)
}

func (h *host) heal() {
	h.healed = true
	h.clearLinks()
	h.j.observe("heal", h.Runner.Now(), "bounded delay=1; restart stopped replicas")
	for id := range h.Replicas {
		if h.Stopped[id] {
			h.restart(id)
		}
	}
}

func (h *host) check() {
	if h.err == nil {
		h.err = h.CheckState()
	}
}

func (h *host) converged() bool {
	if h.Client.Pending() || h.completed != h.config.Operations {
		return false
	}
	// All packets sent before healing or the last response have arrived. Clocks
	// remain armed forever; draining means quiescent work, not an empty heap.
	if h.Runner.Now() < max(h.config.FaultUntil, h.lastCompletion)+14 {
		return false
	}
	for id, r := range h.Replicas {
		if h.Stopped[id] || r.Recovering() || r.ChangingView() || r.State().Applied != uint64(h.config.Operations) || r.State().View != h.Replicas[0].State().View {
			return false
		}
	}
	return true
}
