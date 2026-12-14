// Package vsrsim connects the VSR state machines to the virtual-time runner.
package vsrsim

import (
	"encoding/json"
	"fmt"
	"slices"
	"strconv"

	"github.com/TriNguyen52/Go_VSR/internal/checker"
	"github.com/TriNguyen52/Go_VSR/internal/client"
	"github.com/TriNguyen52/Go_VSR/internal/kv"
	"github.com/TriNguyen52/Go_VSR/internal/sim"
	"github.com/TriNguyen52/Go_VSR/internal/vsr"
)

// Timer intervals are measured in virtual ticks.
const (
	ClockInterval sim.Time = 1
	ReplicaRetry  sim.Time = 10
	ClientRetry   sim.Time = 30
)

// Cluster owns the participants, local timers, and independent checker.
type Cluster struct {
	Runner   sim.Runner
	Replicas []*vsr.Replica
	Client   client.Client
	Checker  checker.Checker
	Stopped  []bool

	membership vsr.Membership
	clock      []sim.TimerToken
	retry      []sim.TimerToken
	input      []vsr.Message
}

// Endpoint maps a numeric participant ID to its simulator address.
func Endpoint(id int) sim.Endpoint { return sim.Endpoint(strconv.Itoa(id)) }

// New creates a three-replica cluster with the given delivery handler.
func New(deliver func(int, sim.Event)) *Cluster {
	return NewCluster(vsr.Membership{}, deliver)
}

// NewCluster registers all members and the client with the virtual runner.
func NewCluster(membership vsr.Membership, deliver func(int, sim.Event)) *Cluster {
	size, endpoints := membership.Size(), membership.Client()+1
	c := &Cluster{
		membership: membership, Client: client.New(membership), Checker: checker.New(membership),
		Replicas: make([]*vsr.Replica, size), Stopped: make([]bool, size),
		clock: make([]sim.TimerToken, size), retry: make([]sim.TimerToken, endpoints),
		input: make([]vsr.Message, endpoints),
	}
	for id := range c.Replicas {
		c.Replicas[id] = vsr.NewReplica(membership, id)
	}
	for id := range endpoints {
		c.Runner.Register(Endpoint(id), func(e sim.Event) { deliver(id, e) })
	}
	return c
}

// StartClocks schedules an initial tick for each replica.
func (c *Cluster) StartClocks() {
	for id := range c.Replicas {
		c.ArmClock(id)
	}
}

// ArmClock schedules the next tick for replica id.
func (c *Cluster) ArmClock(id int) {
	c.clock[id] = c.Runner.Arm(Endpoint(id), "clock", ClockInterval)
}

// Crash closes the journal and cancels local timers. Already-scheduled
// network traffic can still arrive.
func (c *Cluster) Crash(id int) error {
	err := c.Replicas[id].Close()
	c.Stopped[id] = true
	c.Runner.Cancel(Endpoint(id), c.retry[id])
	c.Runner.Cancel(Endpoint(id), c.clock[id])
	return err
}

// Restart replaces a volatile replica with an empty, non-voting replica.
func (c *Cluster) Restart(id int, nonce uint64) []vsr.Effect {
	replica, effects := vsr.NewRecoveringReplica(c.membership, id, nonce)
	c.Replace(id, replica)
	return effects
}

// Replace installs a restarted replica and resets its local checker progress.
func (c *Cluster) Replace(id int, replica *vsr.Replica) {
	c.Replicas[id] = replica
	c.Checker.Restart(id)
	c.Stopped[id] = false
	c.ArmClock(id)
}

// CheckState compares replicas at the same applied position.
func (c *Cluster) CheckState() error {
	type reference struct {
		id       int
		snapshot []kv.Entry
	}
	byPosition := make(map[uint64]reference, len(c.Replicas))
	for id, replica := range c.Replicas {
		state := replica.State()
		if state.Applied > state.Commit || state.Commit > state.Op {
			return fmt.Errorf("invalid counters r%d", id)
		}
		first, exists := byPosition[state.Applied]
		if !exists {
			byPosition[state.Applied] = reference{id: id}
			continue
		}
		// Snapshot the reference only when another replica reaches its position.
		if first.snapshot == nil {
			first.snapshot = c.Replicas[first.id].Snapshot()
			byPosition[state.Applied] = first
		}
		if !slices.Equal(first.snapshot, replica.Snapshot()) {
			return fmt.Errorf("state disagreement at equal applied positions r%d/r%d", first.id, id)
		}
	}
	return nil
}

// Step delivers a message or local timer. If accept is provided, it may drop
// network messages before they reach the endpoint, including a stopped replica.
// Callers rearm clocks after handling the returned effects to preserve order.
func (c *Cluster) Step(id int, e sim.Event, accept func(vsr.Message) bool) (vsr.Message, []vsr.Effect, error) {
	var m vsr.Message
	if e.Kind == sim.Timeout {
		if e.Timer.Name == "clock" {
			effects, err := c.Replicas[id].Tick()
			return m, effects, err
		}
		// Runner delivers only the current timer generation.
		m = c.input[id]
	} else {
		if err := json.Unmarshal(e.Payload, &m); err != nil {
			return m, nil, err
		}
		if (accept != nil && !accept(m)) || (c.membership.Contains(id) && c.Stopped[id]) {
			return m, nil, nil
		}
	}
	if id == c.membership.Client() {
		return m, c.Client.Step(m), nil
	}
	effects, err := c.Replicas[id].Process(m)
	return m, effects, err
}

// Apply handles a single effect so callers can record effects in delivery order.
func (c *Cluster) Apply(owner int, effect vsr.Effect, send func(vsr.Message) error) error {
	switch effect.Kind {
	case vsr.SendEffect:
		return send(effect.Message)
	case vsr.ArmEffect:
		delay := ReplicaRetry
		if owner == c.membership.Client() {
			delay = ClientRetry
		}
		c.input[owner] = effect.Message
		c.retry[owner] = c.Runner.Arm(Endpoint(owner), "retry", delay)
	case vsr.CancelEffect:
		c.Runner.Cancel(Endpoint(owner), c.retry[owner])
	case vsr.ObserveEffect:
		return c.Checker.Observe(effect.Observation)
	default:
		return fmt.Errorf("unknown effect %q", effect.Kind)
	}
	return nil
}

// Schedule serializes a message once and queues each copy in order.
func (c *Cluster) Schedule(m vsr.Message, delays []sim.Time, sent func(uint64)) error {
	if len(delays) == 0 {
		return nil
	}
	data, err := json.Marshal(m)
	if err != nil {
		return err
	}
	for _, delay := range delays {
		sequence := c.Runner.Send(Endpoint(m.From), Endpoint(m.To), data, delay)
		if sent != nil {
			sent(sequence)
		}
	}
	return nil
}
