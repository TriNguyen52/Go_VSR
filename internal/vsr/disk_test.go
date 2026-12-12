package vsr

import (
	"path/filepath"
	"testing"

	"go-vsr/internal/kv"
)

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

func TestDiskErrorFencesViewChange(t *testing.T) {
	r, err := CreateReplica(filepath.Join(t.TempDir(), "replica.wal"), Membership{}, 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })
	for range PrimaryTimeout - 1 {
		if effects := r.AdvanceTime(); len(effects) != 0 {
			t.Fatalf("effects before the view-change deadline: %v", effects)
		}
	}
	if err := r.disk.file.Close(); err != nil {
		t.Fatal(err)
	}
	if effects, err := r.Tick(); err == nil || len(effects) != 0 {
		t.Fatalf("view-change timeout after disk failure: effects=%v err=%v", effects, err)
	}
	if effects, err := r.Process(Message{Kind: ViewRetry, From: 1, To: 1, View: 1}); err == nil || len(effects) != 0 {
		t.Fatalf("view-change retry after disk failure: effects=%v err=%v", effects, err)
	}
}
