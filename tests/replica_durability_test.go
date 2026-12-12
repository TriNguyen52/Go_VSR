package tests

import (
	"go-vsr/internal/kv"
	"go-vsr/internal/vsr"
	"os"
	"path/filepath"
	"testing"
)

func TestFiveReplicaCommitQuorum(t *testing.T) {
	membership, err := vsr.NewMembership(5)
	if err != nil {
		t.Fatal(err)
	}
	r := vsr.NewReplica(membership, 0)
	r.Step(vsr.Message{Kind: vsr.Request, From: membership.Client(), To: 0, RequestID: 1, Command: kv.Command{Op: kv.Add, Key: "x", Value: 1}})
	ack := vsr.Message{Kind: vsr.PrepareOK, From: 1, To: 0, Op: 1}
	for range 3 {
		if out := r.Step(ack); len(out) != 0 || r.State().Commit != 0 {
			t.Fatalf("two replicas formed a quorum: %v", out)
		}
	}
	ack.From = 2
	if out := r.Step(ack); len(out) == 0 || r.State().Commit != 1 {
		t.Fatalf("third replica did not form a quorum: %v", out)
	}
}

func TestDiskViewReplacesPreparedSuffix(t *testing.T) {
	path := filepath.Join(t.TempDir(), "replica.wal")
	r, err := vsr.CreateReplica(path, vsr.Membership{}, 2)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })
	old := kv.Command{Op: kv.Put, Key: "x", Value: 9}
	if _, err := r.Process(vsr.Message{Kind: vsr.Prepare, From: 0, To: 2, Op: 1, RequestID: 1, Command: old}); err != nil {
		t.Fatal(err)
	}
	selected := kv.Command{Op: kv.Put, Key: "x", Value: 2}
	view := vsr.Message{Kind: vsr.StartView, From: 1, To: 2, View: 1, Op: 1, Commit: 1,
		Entries: []vsr.LogEntry{{RequestID: 2, Command: selected}}}
	if _, err := r.Process(view); err != nil {
		t.Fatal(err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	restored, _, err := vsr.OpenReplica(path, vsr.Membership{}, 2)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { restored.Close() })
	if log := restored.Log(); len(log) != 1 || log[0] != selected {
		t.Fatalf("restored the superseded suffix: %v", log)
	}
	if snapshot := restored.Snapshot(); len(snapshot) != 1 || snapshot[0].Value != 2 {
		t.Fatalf("restored the wrong committed value: %v", snapshot)
	}
}

func TestDiskJournalTornTailAndCorruption(t *testing.T) {
	path := filepath.Join(t.TempDir(), "replica.wal")
	r, err := vsr.CreateReplica(path, vsr.Membership{}, 1)
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	out, err := r.Process(vsr.Message{Kind: vsr.Prepare, From: 0, To: 1, Op: 1, RequestID: 1, Command: kv.Command{Op: kv.Add, Key: "x", Value: 1}})
	if err != nil || len(out) != 1 || out[0].Message.Kind != vsr.PrepareOK {
		t.Fatalf("prepare: %v, %v", out, err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// Append a partial copy of the last frame, with a complete header.
	second := int(info.Size())
	if err := os.WriteFile(path, append(data, data[second:len(data)-1]...), 0o600); err != nil {
		t.Fatal(err)
	}
	r, _, err = vsr.OpenReplica(path, vsr.Membership{}, 1)
	if err != nil {
		t.Fatal(err)
	}
	if state := r.State(); state.Op != 1 || state.Commit != 0 || len(r.Snapshot()) != 0 {
		t.Fatalf("prepared suffix was lost or applied: %+v", state)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	data, err = os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 1
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if r, _, err := vsr.OpenReplica(path, vsr.Membership{}, 1); err == nil {
		r.Close()
		t.Fatal("opened a corrupt complete frame")
	}
}
