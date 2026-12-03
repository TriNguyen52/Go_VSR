package campaign

import (
	"reflect"
	"testing"

	"go-vsr/internal/kv"
)

func TestFiveReplicaDurableRestart(t *testing.T) {
	config := Default(1)
	config.Replicas, config.Durable = 5, true
	membership, err := config.membership()
	if err != nil {
		t.Fatal(err)
	}
	h, err := newHost(config, membership, t.TempDir(), journal{trace: &Trace{}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.close)
	h.healed = true
	clientID := membership.Client()
	h.blocked[0][clientID] = true // Lose the reply after the original Add commits.

	runUntil := func(done func() bool) {
		t.Helper()
		for range 3000 {
			if h.err != nil {
				t.Fatal(h.err)
			}
			if done() {
				return
			}
			h.runner.Run(1)
		}
		t.Fatal("cluster did not converge")
	}
	submit := func(command kv.Command) {
		t.Helper()
		out, err := h.client.Start(command)
		if err != nil {
			t.Fatal(err)
		}
		h.effects(clientID, out)
	}

	submit(kv.Command{Op: kv.Add, Key: "x", Value: 1})
	runUntil(func() bool { return h.replicas[0].State().Commit == 1 })
	if !h.client.Pending() {
		t.Fatal("original reply arrived")
	}
	// Stop all five before any backup receives the commit notification. The
	// new view has to reconcile the durable prepared entries and commit index.
	for id := range h.replicas {
		if id != 0 && h.replicas[id].State().Commit != 0 {
			t.Fatalf("backup %d learned the commit before restart", id)
		}
		h.stop(id)
	}
	h.clearLinks()
	for id := range h.replicas {
		h.restart(id)
	}
	runUntil(func() bool { return !h.client.Pending() })
	if got := h.client.Response(); got.View == 0 || got.Op != 1 || got.Result != (kv.Result{Value: 1}) {
		t.Fatalf("retry returned %+v", got)
	}
	submit(kv.Command{Op: kv.Get, Key: "x"})
	runUntil(func() bool { return !h.client.Pending() })
	if got := h.client.Response(); got.Op != 2 || got.Result != (kv.Result{Value: 1}) {
		t.Fatalf("read after restart returned %+v", got)
	}
	runUntil(func() bool {
		for _, replica := range h.replicas {
			if replica.State().Applied != 2 {
				return false
			}
		}
		return true
	})
}

func TestFiveReplicaDurableReplay(t *testing.T) {
	config := Default(1)
	config.Replicas, config.Durable = 5, true
	trace, err := Run(config, testBuild)
	if err != nil || !trace.Result.Complete {
		t.Fatalf("campaign: %v", err)
	}
	replayed, err := Replay(trace, testBuild)
	if err != nil || !reflect.DeepEqual(trace, replayed) {
		t.Fatalf("durable replay diverged: %v", err)
	}
}
