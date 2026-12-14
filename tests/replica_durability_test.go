package tests

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/TriNguyen52/Go_VSR/internal/kv"
	"github.com/TriNguyen52/Go_VSR/internal/vsr"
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
	t.Cleanup(func() {
		if err := r.Close(); err != nil {
			t.Error(err)
		}
	})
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
	t.Cleanup(func() {
		if err := restored.Close(); err != nil {
			t.Error(err)
		}
	})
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
		if err := r.Close(); err != nil {
			t.Error(err)
		}
		t.Fatal("opened a corrupt complete frame")
	}
}

func TestFiveReplicaDurableRestart(t *testing.T) {
	membership, err := vsr.NewMembership(5)
	if err != nil {
		t.Fatal(err)
	}
	h := newGroup(t, membership, func(m vsr.Message) bool { return m.From == 0 && m.To == membership.Client() })
	dir := t.TempDir()
	path := func(id int) string { return filepath.Join(dir, fmt.Sprintf("%d.wal", id)) }
	for id := range h.Replicas {
		r, err := vsr.CreateReplica(path(id), membership, id)
		if err != nil {
			t.Fatal(err)
		}
		h.Replicas[id] = r
		t.Cleanup(func() {
			if err := h.Replicas[id].Close(); err != nil {
				t.Error(err)
			}
		})
	}
	h.StartClocks()
	runUntil := func(done func() bool) {
		t.Helper()
		for range 3000 {
			if done() {
				return
			}
			h.Runner.Run(1)
		}
		t.Fatal("cluster did not converge")
	}
	h.start(t, kv.Command{Op: kv.Add, Key: "x", Value: 1})
	runUntil(func() bool { return h.Replicas[0].State().Commit == 1 })
	if !h.Client.Pending() {
		t.Fatal("original reply arrived")
	}
	// Stop all five before any backup receives the commit notification. The
	// new view has to reconcile the durable prepared entries and commit index.
	for id := range h.Replicas {
		if id != 0 && h.Replicas[id].State().Commit != 0 {
			t.Fatalf("backup %d learned the commit before restart", id)
		}
		if err := h.Crash(id); err != nil {
			t.Fatal(err)
		}
	}
	h.drop = nil
	for id := range h.Replicas {
		r, out, err := vsr.OpenReplica(path(id), membership, id)
		if err != nil {
			t.Fatal(err)
		}
		h.Replace(id, r)
		h.effects(t, id, out)
	}
	runUntil(func() bool { return !h.Client.Pending() })
	if got := h.Client.Response(); got.View == 0 || got.Op != 1 || got.Result != (kv.Result{Value: 1}) {
		t.Fatalf("retry returned %+v", got)
	}
	h.start(t, kv.Command{Op: kv.Get, Key: "x"})
	runUntil(func() bool { return !h.Client.Pending() })
	if got := h.Client.Response(); got.Op != 2 || got.Result != (kv.Result{Value: 1}) {
		t.Fatalf("read after restart returned %+v", got)
	}
	runUntil(func() bool {
		for _, replica := range h.Replicas {
			if replica.State().Applied != 2 {
				return false
			}
		}
		return true
	})
}

func TestDiskErrorFencesReplica(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "*.wal")
	if err != nil {
		t.Fatal(err)
	}
	r, err := vsr.NewReplicaWithJournal(file, vsr.Membership{}, 1)
	if err != nil {
		t.Fatal(err)
	}

	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	prepare := vsr.Message{Kind: vsr.Prepare, From: 0, To: 1, Op: 1, RequestID: 1, Command: kv.Command{Op: kv.Add, Key: "x", Value: 1}}
	for range 2 {
		if out, err := r.Process(prepare); err == nil || len(out) != 0 {
			t.Fatalf("replica exposed an acknowledgement after disk failure: %v, %v", out, err)
		}
	}
}

func TestDiskErrorFencesViewChange(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "*.wal")
	if err != nil {
		t.Fatal(err)
	}
	r, err := vsr.NewReplicaWithJournal(file, vsr.Membership{}, 1)
	if err != nil {
		t.Fatal(err)
	}

	for range vsr.PrimaryTimeout - 1 {
		if effects := r.AdvanceTime(); len(effects) != 0 {
			t.Fatalf("effects before the view-change deadline: %v", effects)
		}
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if effects, err := r.Tick(); err == nil || len(effects) != 0 {
		t.Fatalf("view-change timeout after disk failure: effects=%v err=%v", effects, err)
	}
	if effects, err := r.Process(vsr.Message{Kind: vsr.ViewRetry, From: 1, To: 1, View: 1}); err == nil || len(effects) != 0 {
		t.Fatalf("view-change retry after disk failure: effects=%v err=%v", effects, err)
	}
}

type failingWriter struct {
	writeErr, syncErr error
	short             bool
}

func (w failingWriter) Write(p []byte) (int, error) {
	if w.writeErr != nil {
		return 0, w.writeErr
	}
	if w.short {
		return len(p) - 1, nil
	}
	return len(p), nil
}
func (w failingWriter) Sync() error { return w.syncErr }

func TestWriteRecordErrors(t *testing.T) {
	failure := errors.New("injected I/O failure")
	for _, tc := range []struct {
		name   string
		writer failingWriter
		want   error
	}{
		{"short", failingWriter{short: true}, io.ErrShortWrite},
		{"write", failingWriter{writeErr: failure}, failure},
		{"sync", failingWriter{syncErr: failure}, failure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := vsr.NewReplicaWithJournal(tc.writer, vsr.Membership{}, 1); !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
}

func (failingWriter) Close() error { return nil }

func FuzzOpenReplica(f *testing.F) {
	path := filepath.Join(f.TempDir(), "replica.wal")
	r, err := vsr.CreateReplica(path, vsr.Membership{}, 1)
	if err != nil {
		f.Fatal(err)
	}
	if err := r.Close(); err != nil {
		f.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		f.Fatal(err)
	}
	f.Add([]byte{})
	f.Add(data)
	f.Add(data[:len(data)-1])
	corrupt := bytes.Clone(data)
	corrupt[len(corrupt)-1] ^= 1
	f.Add(corrupt)
	f.Fuzz(func(t *testing.T, data []byte) {
		p := filepath.Join(t.TempDir(), "input.wal")
		if err := os.WriteFile(p, data, 0o600); err != nil {
			t.Fatal(err)
		}
		replica, _, err := vsr.OpenReplica(p, vsr.Membership{}, 1)
		if err != nil {
			return
		}
		if err := replica.Close(); err != nil {
			t.Fatal(err)
		}
		state := replica.State()
		if state.Applied > state.Commit || state.Commit > state.Op {
			t.Fatalf("invalid restored state %+v", state)
		}
	})
}
