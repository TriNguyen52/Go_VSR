package tests

import (
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/TriNguyen52/Go_VSR/internal/kv"
	"github.com/TriNguyen52/Go_VSR/internal/sim"
	"github.com/TriNguyen52/Go_VSR/internal/vsr"
	"github.com/TriNguyen52/Go_VSR/internal/vsrsim"
)

// Scripted faults live at the adapter boundary; all protocol work stays in Step.
type retryCluster struct {
	*vsrsim.Cluster
	nextNonce  uint64
	drop       func(vsr.Message) bool
	deliveries func(vsr.Message) []sim.Time // One delay per copy; nil drops the packet.
	trace      strings.Builder
	applies    []int
	diagram    retryDiagram
}

// Recorded adapter events only; visualization never changes protocol inputs.
type retryDiagram struct {
	diagramTrace
	Timers []retryTimer
}

type retryTimer struct {
	Time     sim.Time
	Endpoint int
	Action   vsr.EffectKind
}

func newRetryCluster(t *testing.T, drop func(vsr.Message) bool) *retryCluster {
	return newGroup(t, vsr.Membership{}, drop)
}

func newGroup(t *testing.T, m vsr.Membership, drop func(vsr.Message) bool) *retryCluster {
	c := &retryCluster{drop: drop, applies: make([]int, m.Size())}
	c.Cluster = vsrsim.NewCluster(m, func(id int, e sim.Event) { c.deliver(t, id, e) })
	return c
}

func (c *retryCluster) crash(t *testing.T, id int) {
	t.Helper()
	if err := c.tryCrash(id); err != nil {
		t.Fatalf("stop replica %d: %v", id, err)
	}
}

func (c *retryCluster) tryCrash(id int) error {
	for other, r := range c.Replicas {
		if other != id && (c.Stopped[other] || r.Recovering()) {
			return fmt.Errorf("replica %d is already stopped or recovering", other)
		}
	}
	return c.Crash(id)
}

func (c *retryCluster) restart(t *testing.T, id int) {
	t.Helper()
	if !c.Stopped[id] {
		t.Fatal("restart requires crash")
	}
	c.nextNonce++
	c.effects(t, id, c.Restart(id, c.nextNonce))
}

func (c *retryCluster) deliver(t *testing.T, id int, e sim.Event) {
	t.Helper()
	if id < len(c.Replicas) && c.Stopped[id] {
		return
	}
	m, effects, err := c.Step(id, e, nil)
	if err != nil {
		t.Fatal(err)
	}
	if e.Kind == sim.Timeout && e.Timer.Name == "clock" {
		c.effects(t, id, effects)
		c.ArmClock(id)
		return
	}
	if e.Kind == sim.Timeout {
		c.diagram.Timers = append(c.diagram.Timers, retryTimer{e.Time, id, "fire"})
	} else {
		for _, record := range c.diagram.Messages {
			if record.ID == e.Sequence {
				at := e.Time
				record.Delivered = &at
				break
			}
		}
	}
	if id == len(c.Replicas) {
		fmt.Fprintf(&c.trace, "t=%d %-10s client request=%d pending=%v value=%d\n", e.Time, m.Kind, m.RequestID, c.Client.Pending(), m.Result.Value)
	} else {
		s := c.Replicas[id].State()
		fmt.Fprintf(&c.trace, "t=%d %-10s r=%d view=%d op=%d commit=%d applied=%d request=%d\n", e.Time, m.Kind, id, s.View, s.Op, s.Commit, s.Applied, m.RequestID)
	}
	c.effects(t, id, effects)
	if err := c.CheckState(); err != nil {
		t.Fatal(err)
	}
}

func (c *retryCluster) send(m vsr.Message) error {
	record := &diagramMessage{Sent: c.Runner.Now(), Message: m}
	c.diagram.Messages = append(c.diagram.Messages, record)
	if c.drop != nil && c.drop(m) {
		fmt.Fprintf(&c.trace, "t=%d DROP %s from=%d to=%d request=%d op=%d\n", c.Runner.Now(), m.Kind, m.From, m.To, m.RequestID, m.Op)
		return nil
	}
	delays := []sim.Time{1}
	if c.deliveries != nil {
		delays = c.deliveries(m)
		fmt.Fprintf(&c.trace, "t=%d SEND %s from=%d to=%d op=%d transfer=%d delays=%v\n", c.Runner.Now(), m.Kind, m.From, m.To, m.Op, m.TransferID, delays)
	}
	return c.Schedule(m, delays, func(sequence uint64) {
		if record.ID != 0 {
			record = &diagramMessage{Sent: c.Runner.Now(), Message: m}
			c.diagram.Messages = append(c.diagram.Messages, record)
		}
		record.ID = sequence
	})
}

func (c *retryCluster) effects(t *testing.T, owner int, effects []vsr.Effect) {
	t.Helper()
	for _, effect := range effects {
		switch effect.Kind {
		case vsr.ArmEffect, vsr.CancelEffect:
			c.diagram.Timers = append(c.diagram.Timers, retryTimer{c.Runner.Now(), owner, effect.Kind})
		case vsr.ObserveEffect:
			c.diagram.States = append(c.diagram.States, diagramState{c.Runner.Now(), effect.Observation})
			if effect.Observation.Kind == vsr.Applied {
				c.applies[owner]++
			}
		}
		if err := c.Apply(owner, effect, c.send); err != nil {
			t.Fatal(err)
		}
	}
}

func (c *retryCluster) start(t *testing.T, command kv.Command) {
	t.Helper()
	effects, err := c.Client.Start(command)
	if err != nil {
		t.Fatal(err)
	}
	c.effects(t, len(c.Replicas), effects)
}

func lossScenario(t *testing.T, kind vsr.Kind) *retryCluster {
	t.Helper()
	dropped := map[[2]int]bool{}
	c := newRetryCluster(t, func(m vsr.Message) bool {
		link := [2]int{m.From, m.To}
		if m.Kind == kind && !dropped[link] {
			dropped[link] = true
			return true
		}
		return false
	})
	c.start(t, commands[1])
	if result := c.Runner.Run(200); !result.Complete || c.Client.Pending() {
		t.Fatalf("incomplete: %+v\n%s", result, c.trace.String())
	}
	if len(dropped) == 0 || c.Client.Response().Result != (kv.Result{Value: 1}) {
		t.Fatal(dropped, c.Client.Response())
	}
	if kind == vsr.Prepare || kind == vsr.PrepareOK {
		if !strings.Contains(c.trace.String(), "RETRY      r=0") || strings.Contains(c.trace.String(), "RETRY      client") {
			t.Fatal("primary timer must recover before the client retries", c.trace.String())
		}
	}
	for id, r := range c.Replicas {
		if r.State() != (vsr.Counters{Op: 1, Commit: 1, Applied: 1}) || c.applies[id] != 1 || !reflect.DeepEqual(r.Snapshot(), []kv.Entry{{Key: "x", Value: 1}}) {
			t.Fatal(id, r.State(), r.Snapshot(), c.applies)
		}
	}
	return c
}

func TestRetryLosses(t *testing.T) {
	for _, kind := range []vsr.Kind{vsr.Request, vsr.Prepare, vsr.PrepareOK, vsr.Reply} {
		t.Run(string(kind), func(t *testing.T) { lossScenario(t, kind) })
	}
}

func TestLostReplyDemo(t *testing.T) {
	c := lossScenario(t, vsr.Reply)
	t.Log("\n" + c.trace.String())
	t.Logf("final x=1; primary applications=%d; request=%d", c.applies[0], c.Client.Response().RequestID)
	if path := os.Getenv("VSR_M4_DIAGRAM_TRACE"); path != "" {
		data, err := json.MarshalIndent(c.diagram, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0644); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRetryWithoutQuorumIsIncomplete(t *testing.T) {
	c := automaticCluster(t)
	c.drop = func(m vsr.Message) bool {
		return m.From == 1 || m.From == 2 || m.To == 1 || m.To == 2
	}
	c.start(t, commands[1])
	until(t, c, func() bool { return c.Runner.Now() >= 250 })
	if !c.Client.Pending() {
		t.Fatal("client finished without a quorum")
	}
	for id, replica := range c.Replicas {
		if state := replica.State(); state.Commit != 0 || state.Applied != 0 {
			t.Fatalf("replica %d committed without a quorum: %+v", id, state)
		}
	}
}

func TestLostPrepareAcksLeaveRequestPending(t *testing.T) {
	c := newRetryCluster(t, func(m vsr.Message) bool { return m.Kind == vsr.PrepareOK })
	c.start(t, commands[1])
	if result := c.Runner.Run(100); result.Complete || !c.Client.Pending() || c.Replicas[0].State().Applied != 0 {
		t.Fatal(result, c.Client.Response(), c.Replicas[0].State())
	}
}

func TestSinglePacketLossStillUsesOneBackup(t *testing.T) {
	for _, kind := range []vsr.Kind{vsr.Prepare, vsr.PrepareOK} {
		t.Run(string(kind), func(t *testing.T) {
			dropped := false
			c := newRetryCluster(t, func(m vsr.Message) bool {
				if m.Kind == kind && !dropped {
					dropped = true
					return true
				}
				return false
			})
			c.start(t, commands[1])
			if result := c.Runner.Run(100); !result.Complete || c.Client.Pending() || !dropped {
				t.Fatal(result)
			}
			if c.Client.Response().Result.Value != 1 || c.applies[0] != 1 || c.Replicas[0].Acknowledgments() != 1 {
				t.Fatal(c.Client.Response(), c.applies)
			}
			if strings.Contains(c.trace.String(), "RETRY") {
				t.Fatal("waited for both backups", c.trace.String())
			}
			// M5 repairs a missing prepare when COMMIT exposes the gap.
		})
	}
}

func TestCachedApplicationError(t *testing.T) {
	c := newRetryCluster(t, nil)
	c.start(t, kv.Command{Op: kv.Put, Key: "x", Value: 9223372036854775807})
	c.Runner.Run(100)
	c.start(t, commands[1])
	if result := c.Runner.Run(100); !result.Complete || c.Client.Pending() {
		t.Fatal(result)
	}
	if c.Client.Response().Result.Error != kv.ErrOverflow {
		t.Fatal(c.Client.Response())
	}
	out := c.Replicas[0].Step(vsr.Message{Kind: vsr.Request, From: vsr.ClientEndpoint, RequestID: 2, Command: commands[1]})
	if len(out) != 1 || out[0].Message.Result != c.Client.Response().Result || c.Replicas[0].State().Applied != 2 {
		t.Fatal(out)
	}
}

func TestDuplicateRequestsAndPrepares(t *testing.T) {
	p, b := vsr.New(0), vsr.New(1)
	request := vsr.Message{Kind: vsr.Request, From: vsr.ClientEndpoint, RequestID: 7, Command: commands[1]}
	prepare := p.Step(request)[0].Message
	ack := b.Step(prepare)[0].Message
	for i := 0; i < 3; i++ {
		out := p.Step(request)
		if len(out) != 2 || !reflect.DeepEqual(out[0].Message, prepare) || p.State().Op != 1 {
			t.Fatal(out, p.State())
		}
		out = b.Step(prepare)
		if len(out) != 1 || !reflect.DeepEqual(out[0].Message, ack) || b.State().Op != 1 || b.State().Applied != 0 {
			t.Fatal(out, b.State())
		}
	}
	bad := request
	bad.Command.Value = 2
	for _, completed := range []bool{false, true} {
		if completed {
			p.Step(ack)
		}
		out := p.Step(bad)
		if len(out) != 1 || out[0].Message.Kind != vsr.Reject || p.State().Op != 1 {
			t.Fatal(out, p.State())
		}
	}
	for i := 0; i < 3; i++ {
		if out := p.Step(ack); len(out) != 0 || p.Acknowledgments() != 1 || p.State().Applied != 1 {
			t.Fatal(out, p.State())
		}
		out := p.Step(request)
		if len(out) != 1 || out[0].Message.Kind != vsr.Reply || out[0].Message.Result.Value != 1 {
			t.Fatal(out)
		}
	}
	// A different command or identity at an existing backup position is rejected.
	for _, field := range []string{"command", "identity"} {
		bad := prepare
		if field == "command" {
			bad.Command.Value++
		} else {
			bad.RequestID++
		}
		if out := b.Step(bad); len(out) != 0 {
			t.Fatal(out)
		}
	}
	// A later request cannot borrow an older op's ACK or retry callback.
	next := request
	next.RequestID = 8
	p.Step(next)
	for _, stale := range []vsr.Message{ack, {Kind: vsr.PrepareOK, From: 1, Op: 2, View: 1}, {Kind: vsr.Retry, Op: 1}} {
		if out := p.Step(stale); len(out) != 0 || p.Acknowledgments() != 0 || p.State().Applied != 1 {
			t.Fatal(out, p.State())
		}
	}
	p.Step(vsr.Message{Kind: vsr.PrepareOK, From: 1, Op: 2})
	if p.State().Applied != 2 || p.Snapshot()[0].Value != 2 {
		t.Fatal(p.State())
	}
	// Cached result stays 1 even after the state has changed to 2.
	if out := p.Step(request); len(out) != 1 || out[0].Message.Result.Value != 1 {
		t.Fatal(out)
	}
}
