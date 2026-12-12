package vsr

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
)

const (
	journalVersion = 1
	frameHeader    = 12 // Length, its complement, and a checksum of the payload.
	maxFrameSize   = 64 << 20
)

type diskRecord struct {
	Version, Size, Replica       int
	View, LastNormalView, Commit uint64
	Prefix                       uint64
	Suffix                       []LogEntry
}

type diskLog struct {
	file                         *os.File
	prefix                       uint64 // On-disk entries still shared by the current in-memory log.
	view, lastNormalView, commit uint64
	err                          error
}

// CreateReplica creates a durable replica for an entirely new group. Each
// replica needs an exclusive path, and callers must serialize its inputs.
func CreateReplica(path string, membership Membership, id int) (*Replica, error) {
	r := NewReplica(membership, id)
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return nil, err
	}
	r.disk = &diskLog{file: file}
	if err := r.persist(); err != nil {
		file.Close()
		return nil, err
	}
	return r, nil
}

// OpenReplica restores the committed store and duplicate results, retains
// the prepared suffix, and durably enters a newer view before issuing votes.
// The caller must own the path exclusively and deliver the returned effects before stepping the replica.
func OpenReplica(path string, membership Membership, id int) (*Replica, []Effect, error) {
	r := NewReplica(membership, id)
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return nil, nil, err
	}
	effects, err := r.restore(file)
	if err != nil {
		file.Close()
		return nil, nil, fmt.Errorf("restore replica %d: %w", id, err)
	}
	return r, effects, nil
}

func (r *Replica) restore(file *os.File) ([]Effect, error) {
	var offset int64
	var view, lastNormal, commit uint64
	for {
		record, end, err := readRecord(file)
		if err != nil {
			return nil, err
		}
		if end {
			break
		}
		if record.Version != journalVersion || record.Size != r.membership.Size() || record.Replica != r.id {
			return nil, errors.New("journal version or replica identity mismatch")
		}
		if record.View < view || record.LastNormalView < lastNormal || record.LastNormalView > record.View ||
			record.Commit < commit || record.Prefix < commit || record.Prefix > uint64(len(r.log)) ||
			record.Commit > record.Prefix+uint64(len(record.Suffix)) ||
			(offset == 0 && (record.View != 0 || record.Commit != 0 || len(record.Suffix) != 0)) {
			return nil, errors.New("invalid journal history")
		}
		r.log = r.log[:record.Prefix]
		var previous uint64
		if len(r.log) > 0 {
			previous = r.log[len(r.log)-1].requestID
		}
		for _, e := range record.Suffix {
			if e.RequestID <= previous {
				return nil, errors.New("out-of-order journal request")
			}
			r.log = append(r.log, entry{requestID: e.RequestID, command: e.Command})
			previous = e.RequestID
		}
		view, lastNormal, commit = record.View, record.LastNormalView, record.Commit
		offset, err = file.Seek(0, io.SeekCurrent)
		if err != nil {
			return nil, err
		}
	}
	if offset == 0 {
		return nil, errors.New("missing journal header")
	}
	if view == ^uint64(0) {
		return nil, errors.New("view numbers exhausted")
	}
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if info.Size() != offset {
		// A crash may leave only part of the final frame. Previously synced
		// frames remain intact and are the only frames that could have voted.
		if err := file.Truncate(offset); err != nil {
			return nil, err
		}
	}
	if _, err := file.Seek(offset, io.SeekStart); err != nil {
		return nil, err
	}
	r.state.View, r.state.Op = view, uint64(len(r.log))
	r.lastNormalView = lastNormal
	r.rebuildRecords()
	var effects []Effect
	r.advance(commit, &effects)
	r.disk = &diskLog{file: file, prefix: r.state.Op, view: view, lastNormalView: lastNormal, commit: commit}
	r.enterView(view + 1)
	if err := r.persist(); err != nil {
		return nil, err
	}
	return append(effects, r.viewRetry()...), nil
}

// Process handles a message and makes protocol state durable before exposing
// any effects. After a write failure the replica must be closed and reopened.
func (r *Replica) Process(m Message) ([]Effect, error) {
	if r.disk != nil && r.disk.err != nil {
		return nil, r.disk.err
	}
	return r.finish(r.step(m))
}

// Tick advances the local clock with the same durability boundary as Process.
func (r *Replica) Tick() ([]Effect, error) {
	if r.disk != nil && r.disk.err != nil {
		return nil, r.disk.err
	}
	return r.finish(r.advanceTime())
}

func (r *Replica) finish(effects []Effect) ([]Effect, error) {
	if d := r.disk; d != nil && (d.prefix != r.state.Op || d.view != r.state.View ||
		d.lastNormalView != r.lastNormalView || d.commit != r.state.Commit) {
		if err := r.persist(); err != nil {
			return nil, err
		}
	}
	return effects, nil
}

func (r *Replica) persist() error {
	d := r.disk
	record := diskRecord{Version: journalVersion, Size: r.membership.Size(), Replica: r.id,
		View: r.state.View, LastNormalView: r.lastNormalView, Commit: r.state.Commit,
		Prefix: d.prefix, Suffix: r.historySuffix(d.prefix)}
	if err := writeRecord(d.file, record); err != nil {
		d.err = fmt.Errorf("sync replica %d journal: %w", r.id, err)
		return d.err
	}
	d.prefix, d.view, d.lastNormalView, d.commit = r.state.Op, r.state.View, r.lastNormalView, r.state.Commit
	return nil
}

// Close releases a durable replica's journal. Further protocol inputs fail.
func (r *Replica) Close() error {
	if r.disk == nil {
		return nil
	}
	file := r.disk.file
	if file == nil {
		return nil
	}
	r.disk.file = nil
	r.disk.err = os.ErrClosed
	return file.Close()
}

func writeRecord(file *os.File, record diskRecord) error {
	var frame bytes.Buffer
	frame.Write(make([]byte, frameHeader))
	if err := gob.NewEncoder(&frame).Encode(record); err != nil {
		return err
	}
	data := frame.Bytes()
	payload := data[frameHeader:]
	if len(payload) > maxFrameSize {
		return errors.New("journal frame exceeds maximum size")
	}
	length := uint32(len(payload))
	binary.LittleEndian.PutUint32(data, length)
	binary.LittleEndian.PutUint32(data[4:], ^length)
	binary.LittleEndian.PutUint32(data[8:], crc32.ChecksumIEEE(payload))
	if _, err := file.Write(data); err != nil {
		return err
	}
	return file.Sync()
}

func readRecord(reader io.Reader) (diskRecord, bool, error) {
	var record diskRecord
	var header [frameHeader]byte
	if _, err := io.ReadFull(reader, header[:]); err != nil {
		return record, err == io.EOF || err == io.ErrUnexpectedEOF, incompleteFrame(err)
	}
	length := binary.LittleEndian.Uint32(header[:])
	if length == 0 || length > maxFrameSize || binary.LittleEndian.Uint32(header[4:]) != ^length {
		return record, false, errors.New("invalid journal frame length")
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(reader, payload); err != nil {
		return record, err == io.EOF || err == io.ErrUnexpectedEOF, incompleteFrame(err)
	}
	if crc32.ChecksumIEEE(payload) != binary.LittleEndian.Uint32(header[8:]) {
		return record, false, errors.New("journal checksum mismatch")
	}
	return record, false, gob.NewDecoder(bytes.NewReader(payload)).Decode(&record)
}

func incompleteFrame(err error) error {
	if err == io.EOF || err == io.ErrUnexpectedEOF {
		return nil
	}
	return err
}
