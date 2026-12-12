package campaign

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"go-vsr/internal/sim"
	"go-vsr/internal/vsr"
)

func TestStallProbeAndReplay(t *testing.T) {
	baseline, err := Run(StallProbe(1, true), testBuild)
	if err != nil || !baseline.Result.Complete || baseline.Result.Quorum.FirstFreshReply > 105 || baseline.Result.Quorum.FreshCompleted < 2 {
		t.Fatalf("baseline did not sustain progress: %+v, %v", baseline.Result, err)
	}
	trace, err := Run(StallProbe(1, false), testBuild)
	if err != nil || !trace.Result.Complete || trace.Result.Quorum.PendingRequest != 0 ||
		trace.Result.Quorum.FirstFreshReply > 105 || trace.Result.Quorum.FreshCompleted < 2 {
		t.Fatalf("send-only replica stalled a healthy quorum: %+v, %v", trace.Result, err)
	}
	if trace.Result.States[0].View != 0 || trace.Result.States[1].View != 0 ||
		trace.Result.States[2].View == 0 {
		t.Fatalf("healthy pair followed an unreachable replica into a new view: %v", trace.Result.States)
	}
	replayed, replayErr := Replay(trace, testBuild)
	if replayErr != nil || !reflect.DeepEqual(replayed, trace) {
		t.Fatalf("send-only regression did not replay: %v", replayErr)
	}
	for i := range trace.Entries {
		if trace.Entries[i].Kind == "quorum" {
			trace.Entries[i].Data = json.RawMessage(`{}`)
			_, err := Replay(trace, testBuild)
			if err == nil || !strings.Contains(err.Error(), "replay divergence") {
				t.Fatalf("replay accepted altered topology: %v", err)
			}
			return
		}
	}
	t.Fatal("missing topology in replay journal")
}

func TestQuorumFaultMatrix(t *testing.T) {
	for _, size := range []int{3, 5} {
		membership, err := vsr.NewMembership(size)
		if err != nil {
			t.Fatal(err)
		}
		for _, quorum := range QuorumMatrix(membership) {
			t.Run(fmt.Sprintf("%d/%v/%s", size, quorum.Healthy, quorum.Fault), func(t *testing.T) {
				config := Default(1)
				config.Replicas, config.FaultUntil = size, 0
				quorum.Observe = 150
				config.Quorum = &quorum
				trace, err := Run(config, testBuild)
				if err != nil || !trace.Result.Complete || trace.Result.Quorum.FreshCompleted == 0 {
					t.Fatalf("unexpected verdict: %+v, %v", trace.Result, err)
				}
				checkPermanentLinks(t, trace, quorum)
				for _, id := range quorum.Healthy {
					if trace.Result.States[id].Applied < uint64(trace.Result.Completed) {
						t.Fatalf("replica %d has not caught up: %+v", id, trace.Result)
					}
				}
			})
		}
	}
}

func TestQuorumDeadlines(t *testing.T) {
	control := StallProbe(1, true)
	control.Quorum.RequestLimit = 4
	trace, err := Run(control, testBuild)
	if err != nil || trace.Result.Quorum.FirstFreshReply != 104 || trace.Result.Quorum.LongestWait != 4 {
		t.Fatalf("reply on the deadline should count: %+v, %v", trace.Result, err)
	}

	config := Default(1)
	config.FaultUntil = 0
	quorum := DefaultQuorum([]int{0, 1}, Stopped)
	quorum.Observe, quorum.CatchUpLimit = 2, 1
	config.Quorum = &quorum
	trace, err = Run(config, testBuild)
	if err == nil || !strings.Contains(err.Error(), "catch-up deadline") || trace.Result.Time != 3 {
		t.Fatalf("catch-up deadline did not stop the run: %+v, %v", trace.Result, err)
	}
}

func checkPermanentLinks(t *testing.T, trace *Trace, quorum QuorumConfig) {
	t.Helper()
	var send vsr.Message
	for _, entry := range trace.Entries {
		switch entry.Kind {
		case "fault", "nonce":
			t.Fatalf("fault state changed during quorum phase: %+v", entry)
		case "effect":
			var effect vsr.Effect
			if err := json.Unmarshal(entry.Data, &effect); err != nil {
				t.Fatal(err)
			}
			if quorum.Fault == Stopped && effect.Kind == vsr.SendEffect &&
				effect.Message.From != trace.Header.Initial.Client && !slices.Contains(quorum.Healthy, effect.Message.From) {
				t.Fatal("stopped replica sent a message")
			}
			send = effect.Message
		case "network":
			var delays []sim.Time
			if err := json.Unmarshal(entry.Data, &delays); err != nil {
				t.Fatal(err)
			}
			incoming := send.To != trace.Header.Initial.Client && !slices.Contains(quorum.Healthy, send.To) && quorum.Fault != ReceiveOnly
			outgoing := send.From != trace.Header.Initial.Client && !slices.Contains(quorum.Healthy, send.From) && quorum.Fault != SendOnly
			if incoming || outgoing {
				if len(delays) != 0 {
					t.Fatalf("blocked message scheduled: %+v", send)
				}
			} else if len(delays) != 1 || delays[0] != 1 {
				t.Fatalf("unblocked message lacks bounded delivery: %+v, %v", send, delays)
			}
		}
	}
}

func TestQuorumPrefixPendingAndRecoveryEligibility(t *testing.T) {
	var pending, ineligible, blockedDelivery bool
	for seed := uint64(1); seed <= 25 && !(pending && ineligible && blockedDelivery); seed++ {
		config := Default(seed)
		config.FaultUntil = 25
		quorum := DefaultQuorum([]int{0, 1}, Isolated)
		config.Quorum = &quorum
		trace, err := Run(config, testBuild)
		if errors.Is(err, ErrQuorumUnavailable) {
			ineligible = true
			if !trace.Result.Quorum.Attempted || trace.Result.Quorum.Eligible || trace.Result.Complete {
				t.Fatalf("ineligible case reported as runnable: %+v", trace.Result)
			}
			continue
		}
		if err != nil {
			t.Fatalf("seed %d: %v", seed, err)
		}
		q := trace.Result.Quorum
		if q.StartedAtTransition > q.CompletedAtTransition {
			pending = true
			if trace.Result.Completed != trace.Result.Started || q.FreshCompleted == 0 {
				t.Fatalf("pending or fresh work failed to finish: %+v", trace.Result)
			}
		}
		for _, entry := range trace.Entries {
			blockedDelivery = blockedDelivery || entry.Kind == "blocked-delivery"
		}
	}
	if !pending || !ineligible || !blockedDelivery {
		t.Fatalf("missing prefix coverage: pending=%t ineligible=%t blocked delivery=%t", pending, ineligible, blockedDelivery)
	}
}
