package vsr

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"go-vsr/internal/kv"
)

func TestFiveReplicaCommitQuorum(t *testing.T) {
	membership, err := NewMembership(5)
	if err != nil {
		t.Fatal(err)
	}
	r := NewReplica(membership, 0)
	r.Step(Message{Kind: Request, From: membership.Client(), To: 0, RequestID: 1, Command: kv.Command{Op: kv.Add, Key: "x", Value: 1}})
	ack := Message{Kind: PrepareOK, From: 1, To: 0, Op: 1}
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

func TestDiskJournalTornTailAndCorruption(t *testing.T) {
	path := filepath.Join(t.TempDir(), "replica.wal")
	r, err := CreateReplica(path, Membership{}, 1)
	if err != nil {
		t.Fatal(err)
	}
	out, err := r.Process(Message{Kind: Prepare, From: 0, To: 1, Op: 1, RequestID: 1, Command: kv.Command{Op: kv.Add, Key: "x", Value: 1}})
	if err != nil || len(out) != 1 || out[0].Message.Kind != PrepareOK {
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
	second := frameHeader + int(binary.LittleEndian.Uint32(data))
	if err := os.WriteFile(path, append(data, data[second:len(data)-1]...), 0o600); err != nil {
		t.Fatal(err)
	}
	r, _, err = OpenReplica(path, Membership{}, 1)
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
	if r, _, err := OpenReplica(path, Membership{}, 1); err == nil {
		r.Close()
		t.Fatal("opened a corrupt complete frame")
	}
}

func TestDiskErrorFencesReplica(t *testing.T) {
	r, err := CreateReplica(filepath.Join(t.TempDir(), "replica.wal"), Membership{}, 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })
	if err := r.disk.file.Close(); err != nil {
		t.Fatal(err)
	}
	prepare := Message{Kind: Prepare, From: 0, To: 1, Op: 1, RequestID: 1, Command: kv.Command{Op: kv.Add, Key: "x", Value: 1}}
	for range 2 {
		if out, err := r.Process(prepare); err == nil || len(out) != 0 {
			t.Fatalf("replica exposed an acknowledgement after disk failure: %v, %v", out, err)
		}
	}
}

func TestDiskViewReplacesPreparedSuffix(t *testing.T) {
	path := filepath.Join(t.TempDir(), "replica.wal")
	r, err := CreateReplica(path, Membership{}, 2)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })
	old := kv.Command{Op: kv.Put, Key: "x", Value: 9}
	if _, err := r.Process(Message{Kind: Prepare, From: 0, To: 2, Op: 1, RequestID: 1, Command: old}); err != nil {
		t.Fatal(err)
	}
	selected := kv.Command{Op: kv.Put, Key: "x", Value: 2}
	view := Message{Kind: StartView, From: 1, To: 2, View: 1, Op: 1, Commit: 1,
		Entries: []LogEntry{{RequestID: 2, Command: selected}}}
	if _, err := r.Process(view); err != nil {
		t.Fatal(err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	restored, _, err := OpenReplica(path, Membership{}, 2)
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
