package tests

import (
	"strings"
	"testing"

	"github.com/TriNguyen52/Go_VSR/internal/checker"
	"github.com/TriNguyen52/Go_VSR/internal/kv"
	"github.com/TriNguyen52/Go_VSR/internal/vsr"
)

func TestReplyUsesIndependentCommittedOrder(t *testing.T) {
	var c checker.Checker
	for i, command := range []kv.Command{{Op: kv.Add, Key: "x", Value: 1}, {Op: kv.Add, Key: "x", Value: 8}} {
		index := uint64(i + 1)
		commit := vsr.Observation{Kind: vsr.Committed, Replica: 0, State: vsr.Counters{View: 2, Op: index, Commit: index}, Index: index, RequestID: index, Command: command}
		if err := c.Observe(commit); err != nil {
			t.Fatal(err)
		}
		if index == 1 {
			c.Restart(0)
			if err := c.Observe(commit); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := c.CheckReply(vsr.Message{Kind: vsr.Reply, RequestID: 2, Op: 2, Commit: 2, Result: kv.Result{Value: 9}}); err != nil {
		t.Fatal(err)
	}
	// A delayed old-view reply is valid for its own identity and position.
	reply := vsr.Message{Kind: vsr.Reply, RequestID: 1, Op: 1, Commit: 1, Result: kv.Result{Value: 1}}
	if err := c.CheckReply(reply); err != nil {
		t.Fatal(err)
	}
	reply.Result.Value = 9
	if err := c.CheckReply(reply); err == nil || !strings.Contains(err.Error(), "reply result") {
		t.Fatal(err)
	}
	reply.RequestID = 2
	if err := c.CheckReply(reply); err == nil || !strings.Contains(err.Error(), "identify committed") {
		t.Fatal(err)
	}
}
