package vsr

// ChangingView reports whether normal participation is fenced.
func (r *Replica) ChangingView() bool { return r.changing }

// LastNormalView returns the last view in which this replica served requests.
func (r *Replica) LastNormalView() uint64 { return r.lastNormalView }

func copyHistory(m Message) Message {
	m.Entries = append([]LogEntry(nil), m.Entries...)
	return m
}

func (r *Replica) historyMessage(kind Kind, to int) Message {
	return Message{Kind: kind, From: r.id, To: to, View: r.state.View,
		LastNormalView: r.lastNormalView, Op: r.state.Op, Commit: r.state.Commit, Entries: r.historySuffix(0)}
}

func validHistory(m Message) bool {
	return m.TransferBase == 0 && m.Op == uint64(len(m.Entries)) && m.Commit <= m.Op && orderedRequests(m.Entries, 0)
}

func (r *Replica) enterView(view uint64) {
	r.elapsed = 0
	r.state.View, r.changing = view, true
	clear(r.starts)
	r.starts[r.id] = true
	clear(r.reports)
	r.report = nil
	clear(r.acks)
	r.transferID, r.wantOp, r.wantCommit = 0, 0, 0
}

func (r *Replica) viewRetry() []Effect {
	out := r.broadcast(nil, Message{Kind: StartViewChange})
	if r.report != nil {
		out = append(out, Effect{Kind: SendEffect, Message: copyHistory(*r.report)})
	}
	return append(out, Effect{Kind: ArmEffect, Message: Message{Kind: ViewRetry, From: r.id, To: r.id, View: r.state.View}})
}

// install preserves the executed prefix and its results, and replaces only the
// speculative suffix. It never replays into an already populated application.
func (r *Replica) install(m Message, out *[]Effect) {
	commit := r.state.Commit
	if m.Op < commit {
		panic("vsr: installation loses committed history")
	}
	for i, e := range m.Entries[:commit] {
		if !r.log[i].matches(e.RequestID, e.Command) {
			panic("vsr: installation conflicts with committed history")
		}
	}
	r.replaceLogSuffix(commit, m.Entries[commit:])
	r.rebuildRecords()
	r.state.View = m.View
	r.changing = false
	r.elapsed = 0
	r.lastNormalView = m.View
	r.transferID, r.wantOp, r.wantCommit = 0, 0, 0
	clear(r.acks)
	*out = append(*out, Effect{Kind: CancelEffect}, Effect{Kind: ObserveEffect, Observation: Observation{
		Kind: Installed, Replica: r.id, State: r.state, Entries: append([]LogEntry(nil), m.Entries...),
	}})
	r.advance(max(m.Commit, r.state.Commit), out)
}

func (r *Replica) viewStep(m Message) ([]Effect, bool) {
	switch m.Kind {
	case Suspect:
		return r.handleSuspect(m), true
	case ViewRetry:
		return r.handleViewRetry(m), true
	}
	member := r.membership.Contains(m.From) && m.From != r.id
	control := m.Kind.isViewControl()
	if !member {
		return nil, control
	}
	// A higher suspicion can fence normal service only after the sender
	// demonstrates a working return path. Confirmations are scoped to the view;
	// retries resend the challenge if either leg was lost.
	if m.Kind == ViewChallenge {
		return r.handleViewChallenge(m), true
	}
	if m.Kind == StartViewChange && m.View > r.state.View {
		return []Effect{{Kind: SendEffect, Message: Message{
			Kind: ViewChallenge, From: r.id, To: m.From, View: m.View,
		}}}, true
	}
	if m.Kind == ViewConfirmation {
		if m.View <= r.state.View && !r.changing {
			return nil, true
		}
		m.Kind = StartViewChange
	}
	// A normal primary helps a replica that missed START_VIEW, even if that
	// replica is still sending an older-view fetch or view-change retry.
	if r.shouldResendView(m) {
		return []Effect{{Kind: SendEffect, Message: r.historyMessage(StartView, m.From)}}, true
	}
	if m.Kind == StartView {
		return r.handleStartView(m), true
	}
	if !control {
		// A newer normal-primary message is evidence of an installed view. Fence
		// the old view and solicit START_VIEW through the same retry protocol.
		if m.View > r.state.View && m.From == r.membership.Primary(m.View) && (m.Kind == Prepare || m.Kind == Commit) {
			r.enterView(m.View)
			return r.viewRetry(), true
		}
		return nil, false
	}
	return r.handleViewVote(m), true
}

func (r *Replica) handleViewVote(m Message) []Effect {
	if m.View < r.state.View {
		return nil
	}
	if m.Kind == DoViewChange && (r.id != r.membership.Primary(m.View) || !validHistory(m) || m.LastNormalView >= m.View) {
		return nil
	}
	var out []Effect
	if m.View > r.state.View {
		r.enterView(m.View)
		out = r.viewRetry()
	}
	if !r.changing {
		return nil
	}
	return r.collectViewReport(m, out)
}

func (r *Replica) handleStartView(m Message) []Effect {
	if m.From != r.membership.Primary(m.View) || m.View < r.state.View || !validHistory(m) {
		return nil
	}
	if m.View == r.state.View && !r.changing {
		return nil
	} // Never roll back an installed view.
	var out []Effect
	r.install(m, &out)
	if m.Op > m.Commit {
		out = append(out, Effect{Kind: SendEffect, Message: Message{Kind: PrepareOK, From: r.id, To: m.From, View: m.View, Op: m.Op}})
	}
	return out
}

func (r *Replica) collectViewReport(m Message, out []Effect) []Effect {
	if m.Kind == StartViewChange {
		r.starts[m.From] = true
	}
	count := 0
	for _, yes := range r.starts {
		if yes {
			count++
		}
	}
	if count >= r.membership.Quorum() && r.report == nil {
		report := r.historyMessage(DoViewChange, r.membership.Primary(r.state.View))
		r.report = &report
		if report.To == r.id {
			r.reports[r.id] = &report
		} else {
			out = append(out, Effect{Kind: SendEffect, Message: copyHistory(report)})
		}
	}
	if m.Kind == DoViewChange && r.reports[m.From] == nil {
		m = copyHistory(m)
		r.reports[m.From] = &m
	}
	return r.tryStartView(out)
}

func (r *Replica) tryStartView(out []Effect) []Effect {
	if r.id != r.membership.Primary(r.state.View) {
		return out
	}
	var reports []Message
	for _, report := range r.reports {
		if report != nil {
			reports = append(reports, copyHistory(*report))
		}
	}
	if len(reports) < r.membership.Quorum() {
		return out
	}
	selected := selectHistory(reports)
	commit := selected.Commit
	if commit > selected.Op {
		panic("vsr: selected log shorter than reported commit")
	}
	out = append(out, Effect{Kind: ObserveEffect, Observation: Observation{Kind: Selected, Replica: r.id,
		State: Counters{View: r.state.View, Op: selected.Op, Commit: commit}, Entries: append([]LogEntry(nil), selected.Entries...), Reports: reports}})
	before := r.state.Commit
	r.install(selected, &out)
	for id := 0; id < r.membership.Size(); id++ {
		if id != r.id {
			out = append(out, Effect{Kind: SendEffect, Message: r.historyMessage(StartView, id)})
		}
	}
	for op := before + 1; op <= r.state.Commit; op++ {
		out = append(out, r.reply(r.membership.Client(), op))
	}
	if r.state.Op > r.state.Commit {
		out = append(out, r.armPrepareRetry())
	}
	return out
}

func (r *Replica) handleSuspect(m Message) []Effect {
	if m.From != r.id || m.View <= r.state.View {
		return nil
	}
	r.enterView(m.View)
	return r.viewRetry()
}

func (r *Replica) handleViewRetry(m Message) []Effect {
	if m.From == r.id && m.View == r.state.View && r.changing {
		return r.viewRetry()
	}
	return nil
}

func (r *Replica) handleViewChallenge(m Message) []Effect {
	if r.changing && m.View == r.state.View {
		return []Effect{{Kind: SendEffect, Message: Message{
			Kind: ViewConfirmation, From: r.id, To: m.From, View: m.View,
		}}}
	}
	return nil
}

func (k Kind) isViewControl() bool {
	switch k {
	case StartViewChange, DoViewChange, StartView, ViewChallenge, ViewConfirmation:
		return true
	}
	return false
}

func (r *Replica) shouldResendView(m Message) bool {
	return !r.changing && r.id == r.membership.Primary(r.state.View) && r.state.View > 0 && m.View <= r.state.View &&
		(m.Kind == StartViewChange || m.Kind == DoViewChange || (m.Kind == FetchState && m.View < r.state.View))
}

// selectHistory requires a validated quorum in replica order. Ties retain
// the first report. The commit watermark comes from the entire quorum.
func selectHistory(reports []Message) Message {
	best := reports[0]
	commit := best.Commit
	for _, report := range reports[1:] {
		commit = max(commit, report.Commit)
		if newerHistory(report, best) {
			best = report
		}
	}
	best.Commit = commit
	return best
}

func newerHistory(a, b Message) bool {
	if a.LastNormalView != b.LastNormalView {
		return a.LastNormalView > b.LastNormalView
	}
	return a.Op > b.Op
}
