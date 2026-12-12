package campaign

import (
	"fmt"
	"reflect"

	"go-vsr/internal/kv"
	"go-vsr/internal/sim"
	"go-vsr/internal/vsr"
	"go-vsr/internal/vsrsim"
)

type host struct {
	*vsrsim.Cluster
	j                                  journal
	config                             Config
	workload, network, crashes, nonces stream
	isolated                           int
	healed                             bool
	started, completed, events         int
	lastCompletion                     sim.Time
	usedNonces                         map[uint64]bool
	err                                error
}

func execute(config Config, build Build, expected *Trace) (*Trace, error) {
	if config.Operations < 1 || config.Operations > 100000 || config.FaultUntil < 0 || config.MaxTime <= config.FaultUntil || config.MaxEvents < 1 {
		return nil, fmt.Errorf("invalid campaign limits")
	}
	trace := &Trace{Header: Header{Version: Version, Build: build, Config: config, Initial: initialState()}}
	h := &host{config: config, isolated: -1, usedNonces: make(map[uint64]bool),
		workload: stream(config.Seeds.Workload), network: stream(config.Seeds.Network),
		crashes: stream(config.Seeds.Crashes), nonces: stream(config.Seeds.Nonces),
		j: journal{trace: trace, expected: expected}}
	h.Cluster = vsrsim.New(h.deliver)
	h.StartClocks()
	// Control events share the same deterministic queue as protocol boundaries.
	h.Runner.Register("faults", func(e sim.Event) {
		h.j.observe("boundary", e.Time, e)
		if h.j.err != nil {
			return
		}
		if e.Time >= config.FaultUntil {
			h.heal()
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
			if !h.Client.Pending() && h.started < config.Operations {
				h.start()
			}
			if h.healed && h.converged() {
				trace.Result.Complete = true
				break
			}
			if h.events >= config.MaxEvents || h.Runner.Now() >= config.MaxTime {
				h.err = fmt.Errorf("incomplete campaign: phase=%s started=%d completed=%d events=%d time=%d", h.phase(), h.started, h.completed, h.events, h.Runner.Now())
				break
			}
			h.Runner.Run(1)
			h.events++
		}
	}()
	trace.Result.Started, trace.Result.Completed, trace.Result.Events = h.started, h.completed, h.events
	trace.Result.Time, trace.Result.TraceSHA256 = h.Runner.Now(), h.Runner.Digest()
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

func (h *host) phase() string {
	if h.healed {
		return "healing"
	}
	return "faults"
}

func (h *host) start() {
	var command kv.Command
	h.j.decide("workload", h.Runner.Now(), &command, func() {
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
	h.effects(vsr.ClientEndpoint, out)
}

func (h *host) deliver(id int, e sim.Event) {
	h.j.observe("boundary", e.Time, e)
	if h.err != nil || h.j.err != nil || (id < vsr.ReplicaCount && h.Stopped[id]) {
		return
	}
	pending := h.Client.Pending()
	_, effects, err := h.Step(id, e)
	if err != nil {
		h.err = err
		return
	}
	h.effects(id, effects)
	if e.Kind == sim.Timeout && e.Timer.Name == "clock" {
		h.ArmClock(id)
	}
	if h.err == nil && h.j.err == nil && pending && !h.Client.Pending() {
		h.err = h.Checker.CheckReply(h.Client.Response())
		h.completed++
		h.lastCompletion = h.Runner.Now()
	}
	h.check()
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
	h.j.decide("network", h.Runner.Now(), &delays, func() {
		if !h.healed && (m.From == h.isolated || m.To == h.isolated || h.network.next()%5 == 0) {
			return
		}
		delays = []sim.Time{healedDelay}
		if !h.healed {
			delays[0] += sim.Time(h.network.next() % 12)
			if h.network.next()%5 == 0 {
				delays = append(delays, 1+sim.Time(h.network.next()%12))
			}
		}
	})
	if h.j.err != nil {
		return h.j.err
	}
	if len(delays) > 2 || (h.healed && !reflect.DeepEqual(delays, []sim.Time{healedDelay})) {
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

func (h *host) unavailable() int {
	for id, r := range h.Replicas {
		if h.Stopped[id] || r.Recovering() {
			return id
		}
	}
	return -1
}

func (h *host) fault() {
	var choice faultChoice
	h.j.decide("fault", h.Runner.Now(), &choice, func() {
		id := h.unavailable()
		if id >= 0 {
			choice = faultChoice{"wait", id}
			if h.Stopped[id] {
				choice.Action = "restart"
			}
			return
		}
		choice = faultChoice{[]string{"crash", "isolate", "connect"}[h.crashes.next()%3], int(h.crashes.next() % vsr.ReplicaCount)}
	})
	if h.j.err != nil {
		return
	}
	if choice.Replica < 0 || choice.Replica >= vsr.ReplicaCount {
		h.err = fmt.Errorf("invalid fault replica")
		return
	}
	id := choice.Replica
	switch choice.Action {
	case "wait":
		if h.unavailable() != id {
			h.err = fmt.Errorf("invalid recovery wait")
		}
	case "restart":
		h.restart(id)
	case "crash":
		if h.unavailable() >= 0 {
			h.err = fmt.Errorf("failure budget exceeded")
			return
		}
		h.Crash(id)
	case "isolate":
		h.isolated = id
	case "connect":
		h.isolated = -1
	default:
		h.err = fmt.Errorf("invalid fault action %q", choice.Action)
	}
	h.check()
}

func (h *host) restart(id int) {
	if !h.Stopped[id] {
		h.err = fmt.Errorf("restart of running replica")
		return
	}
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
	h.effects(id, h.Restart(id, nonce))
}

func (h *host) heal() {
	h.healed, h.isolated = true, -1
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
