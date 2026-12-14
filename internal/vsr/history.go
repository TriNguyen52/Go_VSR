package vsr

import "github.com/TriNguyen52/Go_VSR/internal/kv"

func (e entry) matches(requestID uint64, command kv.Command) bool {
	return e.requestID == requestID && e.command == command
}

func lastRequestID(log []entry) uint64 {
	if len(log) == 0 {
		return 0
	}
	return log[len(log)-1].requestID
}

func orderedRequests(entries []LogEntry, previous uint64) bool {
	for _, e := range entries {
		if e.RequestID <= previous {
			return false
		}
		previous = e.RequestID
	}
	return true
}

func (r *Replica) appendEntry(requestID uint64, command kv.Command) {
	r.log = append(r.log, entry{command: command, requestID: requestID})
	r.state.Op++
	r.records[requestID] = r.state.Op
}

func (r *Replica) historySuffix(prefix uint64) []LogEntry {
	log := r.log[prefix:]
	if len(log) == 0 {
		return nil
	}
	entries := make([]LogEntry, len(log))
	for i, e := range log {
		entries[i] = LogEntry{RequestID: e.requestID, Command: e.command}
	}
	return entries
}

// replaceLogSuffix preserves the retained entries and their cached results.
// Callers validate the suffix first and rebuild the request index once the log
// is ready to use. Journal recovery can apply several frames before rebuilding.
func (r *Replica) replaceLogSuffix(prefix uint64, suffix []LogEntry) {
	if r.disk != nil {
		r.disk.prefix = min(r.disk.prefix, prefix)
	}
	r.log = r.log[:prefix]
	for _, e := range suffix {
		r.log = append(r.log, entry{requestID: e.RequestID, command: e.Command})
	}
}

func (r *Replica) rebuildRecords() {
	r.state.Op = uint64(len(r.log))
	clear(r.records)
	for i, e := range r.log {
		r.records[e.requestID] = uint64(i + 1)
	}
}
