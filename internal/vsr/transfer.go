package vsr

// fetch remembers the largest gap seen. One request ID survives retries; a new
// catch-up gets a new ID. Normal traffic may fill the gap while this is pending.
func (r *Replica) fetch(op, commit uint64) []Effect {
	r.wantOp = max(r.wantOp, op)
	r.wantCommit = max(r.wantCommit, commit)
	if r.transferID != 0 {
		return nil
	}
	if r.transferSequence == ^uint64(0) {
		panic("vsr: transfer IDs exhausted")
	}
	r.transferSequence++
	r.transferID = r.transferSequence
	return r.fetchEffects()
}

func (r *Replica) fetchEffects() []Effect {
	// Keep one entry in common so the backup can check the join.
	base := max(r.state.Op, 1) - 1
	return []Effect{
		{Kind: SendEffect, Message: Message{Kind: FetchState, From: r.id,
			To: r.membership.Primary(r.state.View), View: r.state.View,
			TransferID: r.transferID, TransferBase: base, Commit: r.state.Commit}},
		{Kind: ArmEffect, Message: Message{Kind: TransferRetry, From: r.id,
			To: r.id, View: r.state.View, TransferID: r.transferID}},
	}
}

func (r *Replica) finishTransfer(effects *[]Effect) {
	if r.transferID != 0 && r.state.Op >= r.wantOp && r.state.Commit >= r.wantCommit {
		r.transferID, r.wantOp, r.wantCommit = 0, 0, 0
		*effects = append(*effects, Effect{Kind: CancelEffect})
	}
}

// transfer copies the missing suffix from the current view's primary.
// Step has already checked destination and view. No newer-view installation or
// crash recovery is implied by receiving STATE.
func (r *Replica) transfer(m Message) []Effect {
	primary := r.membership.Primary(r.state.View)
	base := m.TransferBase
	switch m.Kind {
	case TransferRetry:
		if r.id != primary && m.From == r.id && r.transferID != 0 && m.TransferID == r.transferID {
			return r.fetchEffects()
		}
	case FetchState:
		if r.id != primary || !r.membership.Contains(m.From) || m.From == primary ||
			m.TransferID == 0 || m.Commit > r.state.Commit || base >= max(r.state.Op, 1) {
			return nil
		}
		return []Effect{{Kind: SendEffect, Message: Message{Kind: StateTransfer,
			From: r.id, To: m.From, View: r.state.View, TransferID: m.TransferID,
			TransferBase: base, Op: r.state.Op, Commit: r.state.Commit, Entries: r.historySuffix(base)}}}
	case StateTransfer:
		if r.id == primary || m.From != primary || r.transferID == 0 || m.TransferID != r.transferID ||
			base >= max(r.state.Op, 1) || m.Commit > m.Op ||
			m.Op < max(r.state.Op, r.wantOp) || m.Commit < max(r.state.Commit, r.wantCommit) {
			return nil
		}
		if m.Op-base != uint64(len(m.Entries)) || !orderedRequests(m.Entries) {
			return nil
		}
		// Check the overlap, including any prepares received since the fetch.
		overlap := r.log[base:]
		for i, e := range overlap {
			incoming := m.Entries[i]
			if incoming.RequestID != e.requestID || incoming.Command != e.command {
				panic("vsr: same-view state transfer conflicts with local history")
			}
		}
		for _, e := range m.Entries[len(overlap):] {
			r.appendEntry(e.RequestID, e.Command)
		}
		var effects []Effect
		r.advance(m.Commit, &effects)
		r.primaryActivity()
		r.finishTransfer(&effects)
		if r.state.Op > r.state.Commit {
			effects = append(effects, Effect{Kind: SendEffect, Message: Message{Kind: PrepareOK,
				From: r.id, To: primary, View: r.state.View, Op: r.state.Op}})
		}
		return effects
	}
	return nil
}
