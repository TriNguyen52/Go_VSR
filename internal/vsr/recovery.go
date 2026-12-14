package vsr

// NewRecovering constructs an empty, non-voting replacement. The adapter must
// inject a nonzero nonce never reused for this replica, fence old local callbacks,
// and deliver the returned effects. Already-sent network packets may still arrive.
func NewRecovering(id int, nonce uint64) (*Replica, []Effect) {
	return NewRecoveringReplica(Membership{}, id, nonce)
}

// NewRecoveringReplica starts an empty member in the given group.
func NewRecoveringReplica(membership Membership, id int, nonce uint64) (*Replica, []Effect) {
	r := NewReplica(membership, id)
	if nonce == 0 {
		panic("vsr: recovery nonce must be nonzero")
	}
	r.recovering, r.nonce = true, nonce
	return r, r.recoveryRetry()
}

// Recovering reports whether the replica is waiting for recovery reports.
func (r *Replica) Recovering() bool { return r.recovering }

func (r *Replica) recoveryRetry() []Effect {
	var out []Effect
	for id := 0; id < r.membership.Size(); id++ {
		if id != r.id {
			out = append(out, Effect{Kind: SendEffect, Message: Message{
				Kind: Recovery, From: r.id, To: id, Nonce: r.nonce}})
		}
	}
	return append(out, Effect{Kind: ArmEffect, Message: Message{
		Kind: RecoveryRetry, From: r.id, To: r.id, Nonce: r.nonce}})
}

func (r *Replica) recoveryStep(m Message) ([]Effect, bool) {
	member := r.membership.Contains(m.From) && m.From != r.id
	if m.Kind == Recovery {
		if !member || m.Nonce == 0 || r.recovering || r.changing {
			return nil, true
		}
		response := Message{Kind: RecoveryResponse, From: r.id, To: m.From, View: r.state.View, Nonce: m.Nonce}
		if r.id == r.membership.Primary(r.state.View) {
			response = r.historyMessage(RecoveryResponse, m.From)
			response.Nonce = m.Nonce
		}
		return []Effect{{Kind: SendEffect, Message: response}}, true
	}
	if !r.recovering {
		return nil, m.Kind == RecoveryResponse || m.Kind == RecoveryRetry
	}
	if m.Kind == RecoveryRetry && m.From == r.id && m.Nonce == r.nonce {
		return r.recoveryRetry(), true
	}
	// Fence every other input, including view changes, requests, and old retries.
	if m.Kind != RecoveryResponse || !member || m.Nonce != r.nonce {
		return nil, true
	}
	if m.From == r.membership.Primary(m.View) && !validHistory(m) {
		return nil, true
	}
	old := r.recoveryReports[m.From]
	if old != nil && (m.View < old.View || (m.View == old.View && (m.Op < old.Op || m.Commit < old.Commit))) {
		return nil, true
	}
	m = copyHistory(m)
	r.recoveryReports[m.From] = &m
	var count int
	var view uint64
	for _, report := range r.recoveryReports {
		if report != nil {
			count++
			view = max(view, report.View)
		}
	}
	primary := r.recoveryReports[r.membership.Primary(view)]
	if count < r.membership.Quorum() || primary == nil || primary.View != view {
		return nil, true
	}
	var out []Effect
	// install rebuilds request records and replays the committed prefix into the
	// fresh application, including cached results. Only then allow participation.
	r.install(*primary, &out)
	r.recovering = false
	clear(r.recoveryReports)
	return out, true
}
