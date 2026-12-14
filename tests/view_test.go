package tests

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/TriNguyen52/Go_VSR/internal/kv"
	"github.com/TriNguyen52/Go_VSR/internal/sim"
	"github.com/TriNguyen52/Go_VSR/internal/vsr"
)

func viewScenario(t *testing.T, lose vsr.Kind, committed bool) *retryCluster {
	t.Helper()
	c := newRetryCluster(t, nil)
	// r1, the next primary, misses the entire old history. r0 and r2 have it.
	c.deliveries = func(m vsr.Message) []sim.Time {
		if m.To == 1 && (m.Kind == vsr.Prepare || m.Kind == vsr.Commit) {
			return nil
		}
		if !committed && m.Kind == vsr.PrepareOK {
			return nil
		}
		return []sim.Time{1}
	}
	c.start(t, commands[1])
	for i := 0; i < 30; i++ {
		c.Runner.Run(1)
		if (committed && !c.Client.Pending()) || (!committed && c.Replicas[2].State().Op == 1) {
			break
		}
	}
	if c.Replicas[1].State().Op != 0 || c.Replicas[2].State().Op != 1 {
		t.Fatal("lagging primary fixture failed")
	}
	dropped := false
	lost := map[[2]int]bool{}
	c.deliveries = func(m vsr.Message) []sim.Time {
		link := [2]int{m.From, m.To}
		if m.Kind == lose && !lost[link] {
			dropped = true
			lost[link] = true
			return nil
		}
		if m.Kind == vsr.DoViewChange {
			return []sim.Time{1, 2}
		}
		return []sim.Time{1}
	}
	c.effects(t, 2, c.Replicas[2].Step(vsr.Message{Kind: vsr.Suspect, From: 2, To: 2, View: 1}))
	if result := c.Runner.Run(400); !result.Complete || c.Client.Pending() {
		t.Fatalf("incomplete %+v\n%s", result, c.trace.String())
	}
	for id, r := range c.Replicas {
		if r.State() != (vsr.Counters{View: 1, Op: 1, Commit: 1, Applied: 1}) || r.ChangingView() || r.LastNormalView() != 1 || c.applies[id] != 1 {
			t.Fatal(id, r.State(), c.applies)
		}
	}
	if lose != "" && !dropped {
		t.Fatal("loss not exercised")
	}
	if lose == vsr.DoViewChange && !strings.Contains(c.trace.String(), "VIEW_RETRY") {
		t.Fatal("report loss did not require retry")
	}
	// A stale client view must not prevent the new primary returning its cached result.
	out := c.Replicas[1].Step(vsr.Message{Kind: vsr.Request, From: vsr.ClientEndpoint, To: 1, RequestID: 1, Command: commands[1]})
	if len(out) != 1 || out[0].Message.Kind != vsr.Reply || out[0].Message.Result.Value != 1 {
		t.Fatal(out)
	}
	// New work uses the same client and must still complete through normal replication.
	c.start(t, commands[1])
	if result := c.Runner.Run(300); !result.Complete || c.Client.Pending() || c.Client.Response().Result.Value != 2 {
		t.Fatal(result, c.trace.String())
	}
	return c
}

func TestViewChangeLosses(t *testing.T) {
	for _, committed := range []bool{false, true} {
		for _, kind := range []vsr.Kind{vsr.StartViewChange, vsr.ViewChallenge, vsr.ViewConfirmation, vsr.DoViewChange, vsr.StartView} {
			t.Run(fmt.Sprintf("%v/%s", committed, kind), func(t *testing.T) { viewScenario(t, kind, committed) })
		}
	}
}
func TestViewChangeDemo(t *testing.T) {
	c := viewScenario(t, vsr.DoViewChange, true)
	t.Log("\n" + c.trace.String())
	t.Log("lagging r1 acquired op 1; all replicas reached view 1; retry returned x=1; next Add returned x=2")
}

func TestViewSelectionAndFencing(t *testing.T) {
	for _, sameView := range []bool{false, true} {
		t.Run(fmt.Sprint(sameView), func(t *testing.T) {
			r := vsr.New(2) // Primary of view 2.
			r.Step(vsr.Message{Kind: vsr.Suspect, From: 2, To: 2, View: 2})
			older := vsr.Message{Kind: vsr.DoViewChange, From: 0, To: 2, View: 2, Op: 2, Entries: []vsr.LogEntry{{RequestID: 1, Command: commands[1]}, {RequestID: 2, Command: commands[1]}}}
			newer := vsr.Message{Kind: vsr.DoViewChange, From: 1, To: 2, View: 2, LastNormalView: 1, Op: 1, Entries: older.Entries[:1]}
			if sameView {
				newer.LastNormalView = 0
			}
			for i := 0; i < 3; i++ {
				r.Step(older)
			}
			if !r.ChangingView() {
				t.Fatal("duplicates formed a quorum")
			}
			out := r.Step(newer)
			want := uint64(1)
			if sameView {
				want = 2
			}
			if r.State().Op != want || r.State().Commit != 0 || r.ChangingView() {
				t.Fatal(r.State())
			}
			for _, e := range out {
				if e.Kind == vsr.SendEffect && e.Message.Kind == vsr.Reply {
					t.Fatal("reply before new-view ack")
				}
			}
			r.Step(vsr.Message{Kind: vsr.PrepareOK, From: 0, To: 2, View: 0, Op: want})
			if r.State().Commit != 0 {
				t.Fatal("old ack committed retained suffix")
			}
			r.Step(vsr.Message{Kind: vsr.PrepareOK, From: 0, To: 2, View: 2, Op: want})
			if r.State().Commit != want {
				t.Fatal("new ack failed")
			}
		})
	}
	b := vsr.New(1)
	b.Step(vsr.Message{Kind: vsr.Suspect, From: 1, To: 1, View: 1})
	for _, view := range []uint64{0, 1} {
		b.Step(vsr.Message{Kind: vsr.Prepare, From: 0, To: 1, View: view, Op: 1, RequestID: 1, Command: commands[1]})
	}
	if b.State().Op != 0 || b.LastNormalView() != 0 {
		t.Fatal("accepted prepare during change")
	}
	b.Step(vsr.Message{Kind: vsr.Suspect, From: 1, To: 1, View: 2})
	if b.LastNormalView() != 0 {
		t.Fatal("unsuccessful view became last normal view")
	}
}

func TestViewReplacesOnlySpeculativeSuffix(t *testing.T) {
	r := vsr.New(0)
	r.Step(vsr.Message{Kind: vsr.Request, From: 3, RequestID: 1, Command: commands[1]})
	r.Step(vsr.Message{Kind: vsr.PrepareOK, From: 1, Op: 1})
	r.Step(vsr.Message{Kind: vsr.Request, From: 3, RequestID: 2, Command: commands[1]})
	replacement := kv.Command{Op: kv.Add, Key: "x", Value: 7}
	m := vsr.Message{Kind: vsr.StartView, From: 1, To: 0, View: 1, Op: 2, Commit: 1, Entries: []vsr.LogEntry{{RequestID: 1, Command: commands[1]}, {RequestID: 3, Command: replacement}}}
	r.Step(m)
	if r.State().Applied != 1 || r.Snapshot()[0].Value != 1 {
		t.Fatal("replayed committed prefix")
	}
	// Later become primary with this suffix, then finish it and retry the discarded ID.
	r.Step(vsr.Message{Kind: vsr.Suspect, From: 0, To: 0, View: 3})
	r.Step(vsr.Message{Kind: vsr.StartViewChange, From: 1, To: 0, View: 3})
	report := m
	report.Kind = vsr.DoViewChange
	report.View = 3
	report.LastNormalView = 1
	r.Step(report)
	r.Step(vsr.Message{Kind: vsr.PrepareOK, From: 1, View: 3, Op: 2})
	out := r.Step(vsr.Message{Kind: vsr.Request, From: 3, RequestID: 1, Command: commands[1]})
	if len(out) != 1 || out[0].Message.Result.Value != 1 || r.Snapshot()[0].Value != 8 {
		t.Fatal(out, r.Snapshot())
	}
	// A discarded request must not retain a cached or pending record.
	if out := r.Step(vsr.Message{Kind: vsr.Request, From: 3, RequestID: 2, Command: commands[1]}); len(out) != 0 {
		t.Fatal(out)
	}
	before := r.State()
	r.Step(m)
	if r.State() != before {
		t.Fatal("stale start view rolled back state")
	}
}

func TestNewerViewCatchup(t *testing.T) {
	c := newRetryCluster(t, nil)
	c.deliveries = func(m vsr.Message) []sim.Time {
		if m.To == 0 {
			return nil
		}
		return []sim.Time{1}
	}
	c.effects(t, 2, c.Replicas[2].Step(vsr.Message{Kind: vsr.Suspect, From: 2, To: 2, View: 1}))
	if result := c.Runner.Run(100); !result.Complete {
		t.Fatal(result)
	}
	if c.Replicas[0].State().View != 0 {
		t.Fatal("fixture")
	}
	c.deliveries = nil
	c.effects(t, 0, c.Replicas[0].Step(vsr.Message{Kind: vsr.Commit, From: 1, To: 0, View: 1}))
	if result := c.Runner.Run(100); !result.Complete || c.Replicas[0].ChangingView() || c.Replicas[0].State().View != 1 {
		t.Fatal(result, c.trace.String())
	}
}

func TestInstallRetainsLocallyKnownCommit(t *testing.T) {
	r := vsr.New(0)
	r.Step(vsr.Message{Kind: vsr.Request, From: 3, RequestID: 1, Command: commands[1]})
	r.Step(vsr.Message{Kind: vsr.PrepareOK, From: 2, Op: 1})
	// New quorum r1+r2 knows the prepared entry but never learned its commit.
	m := vsr.Message{Kind: vsr.StartView, From: 1, To: 0, View: 1, Op: 1, Entries: []vsr.LogEntry{{RequestID: 1, Command: commands[1]}}}
	out := r.Step(m)
	if r.State().Applied != 1 || r.State().Commit != 1 || r.Snapshot()[0].Value != 1 {
		t.Fatal(r.State())
	}
	ack := false
	for _, e := range out {
		if e.Message.Kind == vsr.PrepareOK {
			ack = true
		}
	}
	if !ack {
		t.Fatal("new primary still needs confirmation despite local commitment")
	}
}

func TestViewMessageOwnership(t *testing.T) {
	r := vsr.New(2)
	r.Step(vsr.Message{Kind: vsr.Prepare, From: 0, To: 2, Op: 1, RequestID: 1, Command: commands[1]})
	r.Step(vsr.Message{Kind: vsr.Suspect, From: 2, To: 2, View: 1})
	out := r.Step(vsr.Message{Kind: vsr.StartViewChange, From: 1, To: 2, View: 1})
	for _, e := range out {
		if e.Message.Kind == vsr.DoViewChange {
			e.Message.Entries[0].Command.Value = 99
		}
	}
	retry := r.Step(vsr.Message{Kind: vsr.ViewRetry, From: 2, To: 2, View: 1})
	for _, e := range retry {
		if e.Message.Kind == vsr.DoViewChange && e.Message.Entries[0].Command != commands[1] {
			t.Fatal("outgoing report aliases frozen retry")
		}
	}
}

func TestSelectHistory(t *testing.T) {
	for _, tc := range []struct {
		name     string
		view, op uint64
		winner   int
	}{
		{"newer shorter history", 3, 4, 1},
		{"older longer history", 1, 9, 0},
		{"same view longer", 2, 6, 1},
		{"stable tie", 2, 5, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := vsr.New(2)
			r.Step(vsr.Message{Kind: vsr.Suspect, From: 2, To: 2, View: 5})
			report := func(from int, view, op, commit uint64) vsr.Message {
				entries := make([]vsr.LogEntry, op)
				for i := range entries {
					entries[i] = vsr.LogEntry{RequestID: uint64(i + 1), Command: commands[1]}
				}
				return vsr.Message{Kind: vsr.DoViewChange, From: from, To: 2, View: 5, LastNormalView: view, Op: op, Commit: commit, Entries: entries}
			}
			r.Step(report(0, 2, 5, 4))
			second := report(1, tc.view, tc.op, 2)
			second.Entries[len(second.Entries)-1].Command = kv.Command{Op: kv.Get, Key: "x"}
			out := r.Step(second)
			for _, effect := range out {
				o := effect.Observation
				if o.Kind != vsr.Selected {
					continue
				}
				if o.State.Commit != 4 || !slices.Equal(o.Entries, o.Reports[tc.winner].Entries) {
					t.Fatalf("unexpected selection %+v", o)
				}
				return
			}
			t.Fatal("missing selection")
		})
	}
}

func TestMembershipLimits(t *testing.T) {
	for _, n := range []int{-1, 0, 1, 2, 4, math.MaxInt} {
		if _, err := vsr.NewMembership(n); err == nil {
			t.Errorf("accepted size %d", n)
		}
	}
	for _, n := range []int{3, 5, 7} {
		m, err := vsr.NewMembership(n)
		if err != nil || m.Quorum() != n/2+1 || m.Contains(-1) || m.Contains(n) || m.Primary(uint64(n)) != 0 {
			t.Errorf("invalid membership for %d: %v", n, err)
		}
	}
}
