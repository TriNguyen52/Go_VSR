package campaign

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"

	"github.com/TriNguyen52/Go_VSR/internal/kv"
	"github.com/TriNguyen52/Go_VSR/internal/sim"
	"github.com/TriNguyen52/Go_VSR/internal/vsr"
	"github.com/TriNguyen52/Go_VSR/internal/vsrsim"
)

type host struct {
	cluster    *vsrsim.Cluster
	membership vsr.Membership
	j          journal
	config     Config
	network    networkState
	workload   workloadState
	recovery   recoveryState
	progress   progress
	quorum     *QuorumResult
	err        error
}

type progress struct {
	started, completed, events     int
	lastCompletion, requestStarted sim.Time
}

func newHost(config Config, membership vsr.Membership, journalDir string, journal journal) (*host, error) {
	endpoints := membership.Client() + 1
	h := &host{config: config, membership: membership, j: journal,
		network:  newNetwork(endpoints, stream(config.Seeds.Network)),
		workload: workloadState{random: stream(config.Seeds.Workload)},
		recovery: recoveryState{journalDir: journalDir, usedNonces: make(map[uint64]bool), crashes: stream(config.Seeds.Crashes), nonces: stream(config.Seeds.Nonces)},
	}
	if config.Quorum != nil {
		h.quorum = &QuorumResult{}
	}
	h.cluster = vsrsim.NewCluster(membership, h.deliver)
	if config.Durable {
		for id := range h.cluster.Replicas {
			replica, err := vsr.CreateReplica(h.recovery.journalPath(id), membership, id)
			if err != nil {
				return nil, errors.Join(err, h.close())
			}
			h.cluster.Replicas[id] = replica
		}
	}
	h.cluster.StartClocks()
	return h, nil
}

func (h *host) close() error {
	var errs []error
	for id, r := range h.cluster.Replicas {
		if r != nil {
			if err := r.Close(); err != nil {
				errs = append(errs, fmt.Errorf("close replica %d: %w", id, err))
			}
		}
	}
	return errors.Join(errs...)
}

func (h *host) deliver(id int, e sim.Event) {
	h.j.observe("boundary", e.Time, e)
	if h.j.err != nil || h.err != nil {
		return
	}
	if h.membership.Contains(id) && h.cluster.Stopped[id] && (h.quorum == nil || e.Kind != sim.Message) {
		return
	}
	pending := h.cluster.Client.Pending()
	_, out, err := h.cluster.Step(id, e, h.acceptDelivery)
	if err != nil {
		h.err = err
		return
	}
	h.effects(id, out)
	if e.Kind == sim.Timeout && e.Timer.Name == "clock" {
		h.cluster.ArmClock(id)
	}
	if h.err == nil && h.j.err == nil && pending && !h.cluster.Client.Pending() {
		h.err = h.cluster.Checker.CheckReply(h.cluster.Client.Response())
		if h.err != nil {
			return
		}
		h.progress.completed++
		h.progress.lastCompletion = h.cluster.Runner.Now()
		h.recordQuorumReply()
	}
	h.check()
}

func (h *host) effects(owner int, effects []vsr.Effect) {
	for _, effect := range effects {
		if h.err != nil || h.j.err != nil {
			return
		}
		h.j.observe("effect", h.cluster.Runner.Now(), effect)
		if h.j.err == nil {
			h.err = h.cluster.Apply(owner, effect, h.send)
		}
	}
}

func execute(config Config, build Build, expected *Trace) (result *Trace, runErr error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}
	membership, err := config.membership()
	if err != nil {
		return nil, err
	}
	size := membership.Size()
	trace := &Trace{Header: Header{Version: Version, Build: build, Config: config, Initial: initialState(membership)}}
	var journalDir string
	if config.Durable {
		journalDir, err = os.MkdirTemp("", "vsr-campaign-")
		if err != nil {
			return nil, err
		}
		defer func() { runErr = errors.Join(runErr, os.RemoveAll(journalDir)) }()
	}
	h, err := newHost(config, membership, journalDir, journal{trace: trace, expected: expected})
	if err != nil {
		return nil, err
	}
	defer func() { runErr = errors.Join(runErr, h.close()) }()
	// Control events share the same deterministic queue as protocol boundaries.
	h.cluster.Runner.Register("faults", h.controlFaults)
	h.cluster.Runner.Arm("faults", "control", min(sim.Time(20), config.FaultUntil))
	trace.Result.Complete = h.runEvents()
	trace.Result.Started, trace.Result.Completed, trace.Result.Events = h.progress.started, h.progress.completed, h.progress.events
	trace.Result.Time, trace.Result.TraceSHA256 = h.cluster.Runner.Now(), h.cluster.Runner.Digest()
	trace.Result.Quorum = h.quorumResult()
	trace.Result.States = make([]vsr.Counters, size)
	trace.Result.Snapshots = make([][]kv.Entry, size)
	for id, r := range h.cluster.Replicas {
		trace.Result.States[id], trace.Result.Snapshots[id] = r.State(), r.Snapshot()
	}
	if h.j.err != nil {
		h.err = h.j.err
	}
	if h.err != nil {
		h.err = fmt.Errorf("phase=%s time=%d events=%d: %w", h.phase(), h.cluster.Runner.Now(), h.progress.events, h.err)
		trace.Failure = h.err.Error()
	}
	if expected != nil && h.j.err == nil && (h.j.position != len(expected.Entries) || !reflect.DeepEqual(trace.Result, expected.Result) || trace.Failure != expected.Failure) {
		h.err = fmt.Errorf("replay divergence at final result or journal length")
	}
	return trace, h.err
}

func (h *host) controlFaults(e sim.Event) {
	h.j.observe("boundary", e.Time, e)
	if h.j.err != nil {
		return
	}
	if e.Time < h.config.FaultUntil {
		h.fault()
		h.cluster.Runner.Arm("faults", "control", min(sim.Time(20), h.config.FaultUntil-e.Time))
		return
	}
	if h.quorum != nil {
		h.freezeQuorum()
		return
	}
	h.heal()
}

func (h *host) runEvents() bool {
	// Preserve a diagnostic journal even when a core invariant panics.
	defer func() {
		if failure := recover(); failure != nil {
			h.err = fmt.Errorf("panic: %v", failure)
		}
	}()
	quorumMode := h.quorum != nil
	for h.err == nil && h.j.err == nil {
		if !quorumMode && h.shouldStart() {
			h.start()
		}
		next, queued := h.cluster.Runner.NextTime()
		now := h.cluster.Runner.Now()
		if (h.network.healed && h.converged()) || (quorumMode && next > now && h.checkQuorumProgress()) {
			return true
		}
		if h.err != nil {
			return false
		}
		// Quorum mode processes every event at its final tick before judging deadlines.
		timeExhausted := now >= h.config.MaxTime
		if quorumMode {
			timeExhausted = next > h.config.MaxTime
		}
		if !queued || h.progress.events >= h.config.MaxEvents || timeExhausted {
			h.err = fmt.Errorf("incomplete campaign: phase=%s started=%d completed=%d events=%d time=%d", h.phase(), h.progress.started, h.progress.completed, h.progress.events, now)
			return false
		}
		if quorumMode && h.shouldStart() {
			h.start()
		}
		if h.err != nil || h.j.err != nil {
			return false
		}
		h.cluster.Runner.Run(1)
		h.progress.events++
	}
	return false
}

func (h *host) phase() string {
	if h.quorum != nil && h.quorum.Attempted {
		return "quorum"
	}
	if h.network.healed {
		return "healing"
	}
	return "faults"
}

type faultChoice struct {
	Action  string
	Replica int
}

func (h *host) unavailable() (count, first int) {
	first = -1
	for id, r := range h.cluster.Replicas {
		if h.cluster.Stopped[id] || r.Recovering() {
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
	h.j.decide("fault", h.cluster.Runner.Now(), &choice, func() {
		count, id := h.unavailable()
		if count > 0 && (count >= h.membership.Quorum()-1 || h.recovery.crashes.next()%2 == 0) {
			choice = faultChoice{"wait", id}
			if h.cluster.Stopped[id] {
				choice.Action = "restart"
			}
			return
		}
		action := []string{"crash", "isolate", "connect"}[h.recovery.crashes.next()%3]
		replica := int(h.recovery.crashes.next() % uint64(h.membership.Size()))
		if h.cluster.Stopped[replica] || h.cluster.Replicas[replica].Recovering() {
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
		if _, first := h.unavailable(); first != id || h.cluster.Stopped[id] {
			h.err = fmt.Errorf("invalid recovery wait")
		}
	case "restart":
		h.restart(id)
	case "crash":
		if count, _ := h.unavailable(); count >= h.membership.Quorum()-1 || h.cluster.Stopped[id] || h.cluster.Replicas[id].Recovering() {
			h.err = fmt.Errorf("failure budget exceeded")
			return
		}
		h.stop(id)
	case "isolate":
		h.network.clearLinks()
		h.network.blockReplica(id, Isolated.blockedLinks())
	case "connect":
		h.network.clearLinks()
	default:
		h.err = fmt.Errorf("invalid fault action %q", choice.Action)
	}
	h.check()
}

func (h *host) heal() {
	h.network.healed = true
	h.network.clearLinks()
	h.j.observe("heal", h.cluster.Runner.Now(), "bounded delay=1; restart stopped replicas")
	for id := range h.cluster.Replicas {
		if h.cluster.Stopped[id] {
			h.restart(id)
		}
	}
}

func (h *host) check() {
	if h.err == nil {
		h.err = h.cluster.CheckState()
	}
}

func (h *host) converged() bool {
	if h.cluster.Client.Pending() || h.progress.completed != h.config.Operations {
		return false
	}
	// All packets sent before healing or the last response have arrived. Clocks
	// remain armed forever; draining means quiescent work, not an empty heap.
	if h.cluster.Runner.Now() < max(h.config.FaultUntil, h.progress.lastCompletion)+14 {
		return false
	}
	for id, r := range h.cluster.Replicas {
		if h.cluster.Stopped[id] || r.Recovering() || r.ChangingView() || r.State().Applied != uint64(h.config.Operations) || r.State().View != h.cluster.Replicas[0].State().View {
			return false
		}
	}
	return true
}

type workloadState struct{ random stream }

func (h *host) shouldStart() bool {
	if h.cluster.Client.Pending() {
		return false
	}
	if h.quorum == nil {
		return h.progress.started < h.config.Operations
	}
	return h.quorumCanStart()
}

func (h *host) start() {
	var command kv.Command
	h.j.decide("workload", h.cluster.Runner.Now(), &command, func() {
		if h.config.Quorum != nil && h.config.Quorum.Probe && h.progress.started == 0 {
			command = kv.Command{Op: kv.Add, Key: "x", Value: 1}
			return
		}
		command = h.workload.nextCommand()
	})
	if h.j.err != nil {
		return
	}
	if command.Op < kv.Put || command.Op > kv.Get {
		h.err = fmt.Errorf("invalid workload command")
		return
	}
	out, err := h.cluster.Client.Start(command)
	if err != nil {
		h.err = err
		return
	}
	h.progress.started++
	h.progress.requestStarted = h.cluster.Runner.Now()
	h.effects(h.membership.Client(), out)
}

func (w *workloadState) nextCommand() kv.Command {
	return kv.Command{Op: kv.Operation(1 + w.random.next()%3), Key: []string{"x", "y", "z"}[w.random.next()%3], Value: int64(w.random.next()%11) - 5}
}

type networkState struct {
	blocked [][]bool
	healed  bool
	random  stream
}

func newNetwork(endpoints int, random stream) networkState {
	n := networkState{blocked: make([][]bool, endpoints), random: random}
	for id := range n.blocked {
		n.blocked[id] = make([]bool, endpoints)
	}
	return n
}

type linkBlock struct{ incoming, outgoing bool }

func (f PermanentFault) blockedLinks() linkBlock {
	switch f {
	case SendOnly:
		return linkBlock{incoming: true}
	case ReceiveOnly:
		return linkBlock{outgoing: true}
	case Isolated, Stopped:
		return linkBlock{incoming: true, outgoing: true}
	default:
		return linkBlock{}
	}
}

func (h *networkState) clearLinks() {
	for _, links := range h.blocked {
		clear(links)
	}
}

func (h *networkState) blockReplica(id int, block linkBlock) {
	for peer := range h.blocked {
		if peer != id {
			h.blocked[peer][id] = h.blocked[peer][id] || block.incoming
			h.blocked[id][peer] = h.blocked[id][peer] || block.outgoing
		}
	}
}

func (h *host) acceptDelivery(m vsr.Message) bool {
	if h.quorum != nil && h.quorum.Eligible && h.network.blocked[m.From][m.To] {
		// The permanent partition also drops pre-transition packets still in flight.
		h.j.observe("blocked-delivery", h.cluster.Runner.Now(), m)
		return false
	}
	return true
}

func (h *host) send(m vsr.Message) error {
	var delays []sim.Time
	blocked := h.network.blocked[m.From][m.To]
	reliable := h.network.healed || h.quorum != nil && h.quorum.Eligible
	h.j.decide("network", h.cluster.Runner.Now(), &delays, func() {
		if blocked || !reliable && h.network.random.next()%5 == 0 {
			return
		}
		delays = []sim.Time{healedDelay}
		if !reliable {
			delays[0] += sim.Time(h.network.random.next() % 12)
			if h.network.random.next()%5 == 0 {
				delays = append(delays, 1+sim.Time(h.network.random.next()%12))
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
	return h.cluster.Schedule(m, delays, nil)
}

type recoveryState struct {
	journalDir      string
	usedNonces      map[uint64]bool
	crashes, nonces stream
}

func (r *recoveryState) registerNonce(nonce uint64) error {
	if nonce == 0 || r.usedNonces[nonce] {
		return fmt.Errorf("zero or reused recovery nonce")
	}
	r.usedNonces[nonce] = true
	return nil
}

func (r *recoveryState) journalPath(id int) string {
	return filepath.Join(r.journalDir, fmt.Sprintf("replica-%d.wal", id))
}

func (h *host) stop(id int) {
	if err := h.cluster.Crash(id); err != nil {
		h.err = err
	}
}

func (h *host) restart(id int) {
	if !h.cluster.Stopped[id] {
		h.err = fmt.Errorf("restart of running replica")
		return
	}
	var out []vsr.Effect
	if h.config.Durable {
		replica, effects, err := vsr.OpenReplica(h.recovery.journalPath(id), h.membership, id)
		if err != nil {
			h.err = err
			return
		}
		h.cluster.Replace(id, replica)
		out = effects
	} else {
		var nonce uint64
		h.j.decide("nonce", h.cluster.Runner.Now(), &nonce, func() {
			for nonce == 0 {
				nonce = h.recovery.nonces.next()
			}
		})
		if h.j.err != nil {
			return
		}
		if err := h.recovery.registerNonce(nonce); err != nil {
			h.err = err
			return
		}
		out = h.cluster.Restart(id, nonce)
	}
	h.effects(id, out)
}
