// Package vsr implements normal VSR request processing of Viewstamped Replication Revisited.
// It supports fixed replica groups, one client, retries, catch-up, and automatic view changes.
package vsr

import (
	"fmt"

	"go-vsr/internal/kv"
)

// Kind identifies a protocol message.
type Kind string

const (
	Request          Kind = "REQUEST"
	Prepare          Kind = "PREPARE"
	PrepareOK        Kind = "PREPARE_OK"
	Commit           Kind = "COMMIT"
	Reply            Kind = "REPLY"
	Retry            Kind = "RETRY"  // Local timer input, never a network message.
	Reject           Kind = "REJECT" // Request ID reused with different command fields.
	FetchState       Kind = "FETCH_STATE"
	StateTransfer    Kind = "STATE"
	TransferRetry    Kind = "TRANSFER_RETRY" // Local input, never a network message.
	Suspect          Kind = "SUSPECT"        // Local input naming a strictly newer view.
	ViewRetry        Kind = "VIEW_RETRY"
	StartViewChange  Kind = "START_VIEW_CHANGE"
	ViewChallenge    Kind = "VIEW_CHALLENGE"
	ViewConfirmation Kind = "VIEW_CONFIRMATION"
	DoViewChange     Kind = "DO_VIEW_CHANGE"
	StartView        Kind = "START_VIEW"
	Recovery         Kind = "RECOVERY"
	RecoveryResponse Kind = "RECOVERY_RESPONSE"
	RecoveryRetry    Kind = "RECOVERY_RETRY" // Local timer input.
)

// Message carries a client request, replication message, or reply.
// From and To identify the sender and receiver; their identities are trusted.
// Command is used in requests and prepares.
// Op identifies a log position in prepares, acknowledgments, and replies.
// Commit tells backups how far the primary has committed.
// Result carries the reply to the client.
// Entries is read-only during Step; emitted history messages own their log copy.
type Message struct {
	Nonce            uint64 // Injected fresh recovery identity; never reused across restarts.
	LastNormalView   uint64
	Kind             Kind
	From, To         int
	View, Op, Commit uint64
	Command          kv.Command
	Result           kv.Result
	RequestID        uint64     // Client request identity.
	TransferID       uint64     // Separate from client request IDs; scoped to requester and view.
	TransferBase     uint64     `json:",omitempty"` // Number of leading entries omitted in same-view catch-up.
	Entries          []LogEntry // Full history, or a same-view suffix with one overlapping entry.
}

// LogEntry transfers request identity and command, never cached application results.
type LogEntry struct {
	RequestID uint64
	Command   kv.Command
}

// Counters records a replica's progress.
// Op is the last position in its log, Commit is the last committed position, and Applied is the last command it has executed.
// Applied <= Commit <= Op. View increases when entering a view change.
type Counters struct{ View, Op, Commit, Applied uint64 }

// Transition identifies a report that a command was committed or executed.
type Transition string

const (
	Committed Transition = "committed"
	Applied   Transition = "applied"
	Selected  Transition = "selected"
	Installed Transition = "installed"
)

// Observation reports one command being committed or executed.
// State records the counters at that moment.
// Result is used only when the command has been executed.
type Observation struct {
	Entries   []LogEntry
	Reports   []Message // Distinct reports used for history selection.
	Kind      Transition
	Replica   int
	State     Counters
	Index     uint64
	Command   kv.Command
	Result    kv.Result
	RequestID uint64
}

// EffectKind identifies work returned by Step for the caller to handle.
type EffectKind string

const (
	SendEffect    EffectKind = "send"
	ObserveEffect EffectKind = "observe"
	ArmEffect     EffectKind = "arm-retry"
	CancelEffect  EffectKind = "cancel-retry"
)

// Effect asks the caller to send, observe, or arm/cancel its local retry timer.
// ArmEffect stores Message for delivery as a local input after a positive delay.
// The adapter owns timer generations and must discard replaced/canceled events.
// CancelEffect cancels the caller's timer; its Message is unused.
// The caller must handle every effect and reject unknown kinds.
type Effect struct {
	Kind        EffectKind
	Message     Message
	Observation Observation
}

// Replica stores one member's log, application state, and progress.
type Replica struct {
	membership         Membership
	disk               *diskLog
	recovering         bool
	nonce              uint64
	recoveryReports    []*Message
	pendingClient      uint64 // Latest request seen directly from the client.
	elapsed            uint64 // Logical time units since primary activity or view entry.
	changing           bool
	lastNormalView     uint64
	starts             []bool
	reports            []*Message
	report             *Message // Frozen report for retries in this view.
	id                 int
	state              Counters
	log                []entry
	store              kv.Store
	records            map[uint64]uint64 // Request ID -> log position; retained for bounded runs.
	acks               []bool
	transferSequence   uint64
	transferID         uint64 // Zero means no catch-up is pending.
	wantOp, wantCommit uint64
}

type entry struct {
	command   kv.Command
	requestID uint64
	result    kv.Result
}

// New creates an empty replica in the default group.
func New(id int) *Replica { return NewReplica(Membership{}, id) }

// NewReplica creates an empty replica in view zero of the given group.
func NewReplica(membership Membership, id int) *Replica {
	if !membership.Contains(id) {
		panic(fmt.Sprintf("vsr: invalid replica ID %d (group size %d)", id, membership.Size()))
	}
	size := membership.Size()
	return &Replica{membership: membership, id: id, records: make(map[uint64]uint64),
		starts: make([]bool, size), acks: make([]bool, size),
		reports: make([]*Message, size), recoveryReports: make([]*Message, size)}
}

// State returns a copy of the replica's progress counters.
func (r *Replica) State() Counters { return r.state }

// Log returns a copy of the log, including commands not yet committed.
func (r *Replica) Log() []kv.Command {
	commands := make([]kv.Command, len(r.log))
	for i, e := range r.log {
		commands[i] = e.command
	}
	return commands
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

func (r *Replica) rebuildRecords() {
	clear(r.records)
	for i, e := range r.log {
		r.records[e.requestID] = uint64(i + 1)
	}
}

// Acknowledgments returns the distinct backup count for the latest proposal.
func (r *Replica) Acknowledgments() int {
	n := 0
	for _, ack := range r.acks {
		if ack {
			n++
		}
	}
	return n
}

// Snapshot returns a sorted copy of the key-value store.
// It includes commands executed through the Applied position.
func (r *Replica) Snapshot() []kv.Entry { return r.store.Snapshot() }

// Step handles one message. Adapters that use a disk log should call Process
// to handle storage errors instead of panicking.
func (r *Replica) Step(m Message) []Effect {
	effects, err := r.Process(m)
	if err != nil {
		panic(err)
	}
	return effects
}

func (r *Replica) step(m Message) []Effect {
	if m.To != r.id {
		return nil
	}
	if effects, handled := r.recoveryStep(m); handled {
		return effects
	}
	if effects, handled := r.viewStep(m); handled {
		return effects
	}
	if r.changing || (m.Kind != Request && m.View != r.state.View) {
		return nil
	}
	primary := r.membership.Primary(r.state.View)
	var effects []Effect
	send := func(m Message) {
		m.From, m.View = r.id, r.state.View
		effects = append(effects, Effect{Kind: SendEffect, Message: m})
	}
	broadcast := func(m Message) {
		for id := 0; id < r.membership.Size(); id++ {
			if id != r.id {
				m.To = id
				send(m)
			}
		}
	}
	prepare := func() {
		e := r.log[r.state.Op-1]
		broadcast(Message{Kind: Prepare, Op: r.state.Op, Commit: r.state.Commit, Command: e.command, RequestID: e.requestID})
	}
	arm := func() {
		effects = append(effects, Effect{Kind: ArmEffect, Message: Message{Kind: Retry, From: r.id, To: r.id, View: r.state.View, Op: r.state.Op}})
	}
	switch m.Kind {
	case FetchState, StateTransfer, TransferRetry:
		return r.transfer(m)
	case Request:
		if m.From != r.membership.Client() || m.RequestID == 0 {
			return nil
		}
		if r.id != primary {
			r.pendingClient = max(r.pendingClient, m.RequestID)
			return nil
		}
		if op, ok := r.records[m.RequestID]; ok {
			e := r.log[op-1]
			if e.command != m.Command {
				send(Message{Kind: Reject, To: m.From, RequestID: m.RequestID})
			} else if op <= r.state.Commit {
				send(Message{Kind: Reply, To: m.From, RequestID: m.RequestID, Op: op, Commit: r.state.Commit, Result: e.result})
			} else {
				prepare() // Reuse the pending position and its existing timer.
			}
			return effects
		}
		if r.state.Op != r.state.Commit || (len(r.log) > 0 && m.RequestID <= r.log[len(r.log)-1].requestID) {
			return nil
		}
		r.appendEntry(m.RequestID, m.Command)
		clear(r.acks)
		prepare()
		arm()
	case Retry:
		if r.id != primary || m.From != r.id || m.Op != r.state.Op || r.state.Op == r.state.Commit {
			return nil
		}
		prepare()
		arm()
	case Prepare:
		if r.id == primary || m.From != primary || m.Op == 0 || m.Commit >= m.Op || m.RequestID == 0 {
			return nil
		}
		if m.Op > r.state.Op+1 {
			r.primaryActivity()
			return r.fetch(m.Op, m.Commit)
		}
		if m.Op <= r.state.Op {
			e := r.log[m.Op-1]
			if e.command != m.Command || e.requestID != m.RequestID {
				return nil
			}
		} else {
			if _, exists := r.records[m.RequestID]; exists {
				return nil
			}
			if len(r.log) > 0 && m.RequestID <= r.log[len(r.log)-1].requestID {
				return nil
			}
			r.appendEntry(m.RequestID, m.Command)
		}
		r.advance(m.Commit, &effects)
		r.primaryActivity()
		send(Message{Kind: PrepareOK, To: primary, Op: m.Op})
		r.finishTransfer(&effects)
	case PrepareOK:
		if r.id != primary || !r.membership.Contains(m.From) || m.From == primary ||
			m.Op != r.state.Op || m.Op <= r.state.Commit {
			return nil
		}
		r.acks[m.From] = true
		if 1+r.Acknowledgments() < r.membership.Quorum() {
			return nil
		}
		result := r.advance(m.Op, &effects)
		// Tell backups about the commit immediately instead of waiting
		// for the next prepare or a periodic COMMIT.
		broadcast(Message{Kind: Commit, Commit: r.state.Commit})
		send(Message{Kind: Reply, To: r.membership.Client(), RequestID: r.log[m.Op-1].requestID, Op: m.Op, Commit: r.state.Commit, Result: result})
		effects = append(effects, Effect{Kind: CancelEffect})
	case Commit:
		if r.id == primary || m.From != primary {
			return nil
		}
		if m.Commit > r.state.Op {
			r.primaryActivity()
			return r.fetch(m.Commit, m.Commit)
		}
		r.advance(m.Commit, &effects)
		r.primaryActivity()
		r.finishTransfer(&effects)
	}
	return effects
}

func (r *Replica) appendEntry(requestID uint64, command kv.Command) {
	r.log = append(r.log, entry{command: command, requestID: requestID})
	r.state.Op++
	r.records[requestID] = r.state.Op
}

// advance commits and executes log entries in order through target.
func (r *Replica) advance(target uint64, effects *[]Effect) kv.Result {
	var result kv.Result
	for r.state.Commit < target {
		r.state.Commit++
		e := &r.log[r.state.Commit-1]
		command := e.command
		observe := func(kind Transition, value kv.Result) {
			*effects = append(*effects, Effect{Kind: ObserveEffect, Observation: Observation{
				Kind: kind, Replica: r.id, State: r.state, Index: r.state.Commit,
				Command: command, Result: value, RequestID: e.requestID,
			}})
		}
		observe(Committed, kv.Result{})
		result = r.store.Apply(command)
		e.result = result
		r.state.Applied++
		observe(Applied, result)
	}
	return result
}
