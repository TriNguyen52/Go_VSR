// Package vsr implements normal VSR request processing of Viewstamped Replication Revisited.
// It supports fixed replica groups, one client, retries, catch-up, and automatic view changes.
package vsr

import (
	"fmt"

	"github.com/TriNguyen52/Go_VSR/internal/kv"
)

// Kind identifies a protocol message.
type Kind string

// Protocol inputs include network messages and local timer events.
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

// Transitions describe log progress and changes of view.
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

// Effect kinds tell the adapter which action to take.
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
	switch m.Kind {
	case FetchState, StateTransfer, TransferRetry:
		return r.transfer(m)
	case Request:
		return r.handleRequest(m, primary)
	case Retry:
		if r.id != primary || m.From != r.id || m.Op != r.state.Op || r.state.Op == r.state.Commit {
			return nil
		}
		return r.prepareAndArmRetry()
	case Prepare:
		return r.handlePrepare(m, primary)
	case PrepareOK:
		return r.handlePrepareOK(m, primary)
	case Commit:
		return r.handleCommit(m, primary)
	}
	return nil
}

func (r *Replica) handlePrepare(m Message, primary int) []Effect {
	var effects []Effect

	if r.id == primary || m.From != primary || m.Op == 0 || m.Commit >= m.Op || m.RequestID == 0 {
		return nil
	}
	if m.Op > r.state.Op+1 {
		r.primaryActivity()
		return r.fetch(m.Op, m.Commit)
	}
	if m.Op <= r.state.Op {
		if !r.log[m.Op-1].matches(m.RequestID, m.Command) {
			return nil
		}
	} else {
		if m.RequestID <= lastRequestID(r.log) {
			return nil
		}
		r.appendEntry(m.RequestID, m.Command)
	}
	r.advance(m.Commit, &effects)
	r.primaryActivity()
	effects = append(effects, r.send(Message{Kind: PrepareOK, To: primary, Op: m.Op}))
	r.finishTransfer(&effects)

	return effects
}

func (r *Replica) handlePrepareOK(m Message, primary int) []Effect {
	var effects []Effect

	if r.id != primary || !r.membership.Contains(m.From) || m.From == primary ||
		m.Op != r.state.Op || m.Op <= r.state.Commit {
		return nil
	}
	r.acks[m.From] = true
	if 1+r.Acknowledgments() < r.membership.Quorum() {
		return nil
	}
	r.advance(m.Op, &effects)
	// Tell backups about the commit immediately instead of waiting
	// for the next prepare or a periodic COMMIT.
	effects = r.broadcast(effects, Message{Kind: Commit, Commit: r.state.Commit})
	effects = append(effects, r.reply(r.membership.Client(), m.Op))
	effects = append(effects, Effect{Kind: CancelEffect})

	return effects
}

func (r *Replica) handleCommit(m Message, primary int) []Effect {
	var effects []Effect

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
	return effects
}

func (r *Replica) handleRequest(m Message, primary int) []Effect {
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
			return []Effect{r.send(Message{Kind: Reject, To: m.From, RequestID: m.RequestID})}
		}
		if op <= r.state.Commit {
			return []Effect{r.reply(m.From, op)}
		}
		// Reuse the pending position and its existing timer.
		return r.prepare()
	}
	if r.state.Op != r.state.Commit || m.RequestID <= lastRequestID(r.log) {
		return nil
	}
	r.appendEntry(m.RequestID, m.Command)
	clear(r.acks)
	return r.prepareAndArmRetry()
}

func (r *Replica) send(m Message) Effect {
	m.From, m.View = r.id, r.state.View
	return Effect{Kind: SendEffect, Message: m}
}

func (r *Replica) broadcast(effects []Effect, m Message) []Effect {
	for id := 0; id < r.membership.Size(); id++ {
		if id != r.id {
			m.To = id
			effects = append(effects, r.send(m))
		}
	}
	return effects
}

func (r *Replica) reply(to int, op uint64) Effect {
	e := r.log[op-1]
	return r.send(Message{Kind: Reply, To: to, RequestID: e.requestID, Op: op, Commit: r.state.Commit, Result: e.result})
}

func (r *Replica) prepare() []Effect {
	e := r.log[r.state.Op-1]
	return r.broadcast(nil, Message{Kind: Prepare, Op: r.state.Op, Commit: r.state.Commit, Command: e.command, RequestID: e.requestID})
}

func (r *Replica) prepareAndArmRetry() []Effect {
	return append(r.prepare(), r.armPrepareRetry())
}

func (r *Replica) armPrepareRetry() Effect {
	return Effect{Kind: ArmEffect, Message: Message{
		Kind: Retry, From: r.id, To: r.id, View: r.state.View, Op: r.state.Op,
	}}
}

// advance commits and executes log entries in order through target.
func (r *Replica) advance(target uint64, effects *[]Effect) {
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
		e.result = r.store.Apply(command)
		r.state.Applied++
		observe(Applied, e.result)
	}
}
