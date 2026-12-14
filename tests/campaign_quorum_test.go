package tests

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/TriNguyen52/Go_VSR/internal/campaign"
	"github.com/TriNguyen52/Go_VSR/internal/sim"
	"github.com/TriNguyen52/Go_VSR/internal/vsr"
)

func TestStallProbeAndReplay(t *testing.T) {
	baseline, err := campaign.Run(campaign.StallProbe(1, true), testBuild)
	if err != nil || !baseline.Result.Complete || baseline.Result.Quorum.FirstFreshReply > 105 || baseline.Result.Quorum.FreshCompleted < 2 {
		t.Fatalf("baseline did not sustain progress: %+v, %v", baseline.Result, err)
	}
	trace, err := campaign.Run(campaign.StallProbe(1, false), testBuild)
	if err != nil || !trace.Result.Complete || trace.Result.Quorum.PendingRequest != 0 ||
		trace.Result.Quorum.FirstFreshReply > 105 || trace.Result.Quorum.FreshCompleted < 2 {
		t.Fatalf("send-only replica stalled a healthy quorum: %+v, %v", trace.Result, err)
	}
	if trace.Result.States[0].View != 0 || trace.Result.States[1].View != 0 ||
		trace.Result.States[2].View == 0 {
		t.Fatalf("healthy pair followed an unreachable replica into a new view: %v", trace.Result.States)
	}
	replayed, replayErr := campaign.Replay(trace, testBuild)
	if replayErr != nil || !reflect.DeepEqual(replayed, trace) {
		t.Fatalf("send-only regression did not replay: %v", replayErr)
	}
	for i := range trace.Entries {
		if trace.Entries[i].Kind == "quorum" {
			trace.Entries[i].Data = json.RawMessage(`{}`)
			_, err := campaign.Replay(trace, testBuild)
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
		for _, quorum := range campaign.QuorumMatrix(membership) {
			t.Run(fmt.Sprintf("%d/%v/%s", size, quorum.Healthy, quorum.Fault), func(t *testing.T) {
				config := campaign.Default(1)
				config.Replicas, config.FaultUntil = size, 0
				quorum.Observe = 150
				config.Quorum = &quorum
				trace, err := campaign.Run(config, testBuild)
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

func TestQuorumMatrixOwnsEachReplicaList(t *testing.T) {
	cases := campaign.QuorumMatrix(vsr.Membership{})
	if len(cases) != 12 {
		t.Fatalf("got %d cases, want 12", len(cases))
	}
	cases[0].Healthy[0] = 2
	if !slices.Equal(cases[1].Healthy, []int{0, 1}) {
		t.Fatalf("updating one case changed another: %v", cases[1].Healthy)
	}
}

func TestQuorumDeadlines(t *testing.T) {
	control := campaign.StallProbe(1, true)
	control.Quorum.RequestLimit = 4
	trace, err := campaign.Run(control, testBuild)
	if err != nil || trace.Result.Quorum.FirstFreshReply != 104 || trace.Result.Quorum.LongestWait != 4 {
		t.Fatalf("reply on the deadline should count: %+v, %v", trace.Result, err)
	}

	config := campaign.Default(1)
	config.FaultUntil = 0
	quorum := campaign.DefaultQuorum([]int{0, 1}, campaign.Stopped)
	quorum.Observe, quorum.CatchUpLimit = 2, 1
	config.Quorum = &quorum
	trace, err = campaign.Run(config, testBuild)
	if err == nil || !strings.Contains(err.Error(), "catch-up deadline") || trace.Result.Time != 3 {
		t.Fatalf("catch-up deadline did not stop the run: %+v, %v", trace.Result, err)
	}
}

func checkPermanentLinks(t *testing.T, trace *campaign.Trace, quorum campaign.QuorumConfig) {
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
			if quorum.Fault == campaign.Stopped && effect.Kind == vsr.SendEffect &&
				effect.Message.From != trace.Header.Initial.Client && !slices.Contains(quorum.Healthy, effect.Message.From) {
				t.Fatal("stopped replica sent a message")
			}
			send = effect.Message
		case "network":
			var delays []sim.Time
			if err := json.Unmarshal(entry.Data, &delays); err != nil {
				t.Fatal(err)
			}
			incoming := send.To != trace.Header.Initial.Client && !slices.Contains(quorum.Healthy, send.To) && quorum.Fault != campaign.ReceiveOnly
			outgoing := send.From != trace.Header.Initial.Client && !slices.Contains(quorum.Healthy, send.From) && quorum.Fault != campaign.SendOnly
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
	for seed := uint64(1); seed <= 25 && (!pending || !ineligible || !blockedDelivery); seed++ {
		config := campaign.Default(seed)
		config.FaultUntil = 25
		quorum := campaign.DefaultQuorum([]int{0, 1}, campaign.Isolated)
		config.Quorum = &quorum
		trace, err := campaign.Run(config, testBuild)
		if errors.Is(err, campaign.ErrQuorumUnavailable) {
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

func TestDirectionalPartition(t *testing.T) {
	for _, tc := range []struct {
		fault              campaign.PermanentFault
		incoming, outgoing bool
	}{
		{campaign.Stopped, true, true}, {campaign.Isolated, true, true}, {campaign.SendOnly, true, false}, {campaign.ReceiveOnly, false, true},
	} {
		t.Run(string(tc.fault), func(t *testing.T) {
			config := campaign.Default(1)
			config.FaultUntil = 0
			q := campaign.DefaultQuorum([]int{0, 1}, tc.fault)
			config.Quorum = &q
			trace, err := campaign.Run(config, testBuild)
			if err != nil {
				t.Fatal(err)
			}
			for _, entry := range trace.Entries {
				if entry.Kind != "quorum" {
					continue
				}
				var topology struct{ Blocked [][]bool }
				if err := json.Unmarshal(entry.Data, &topology); err != nil {
					t.Fatal(err)
				}
				for _, peer := range []int{0, 1, 3} {
					if topology.Blocked[peer][2] != tc.incoming || topology.Blocked[2][peer] != tc.outgoing || topology.Blocked[2][2] {
						t.Errorf("invalid links %v", topology.Blocked)
					}
				}
				return
			}
			t.Fatal("missing quorum topology")
		})
	}
}
