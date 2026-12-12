// Package vsrsim connects the VSR state machines to the virtual-time runner.
package vsrsim

import (
	"encoding/json"
	"fmt"
	"slices"
	"strconv"

	"go-vsr/internal/checker"
	"go-vsr/internal/client"
	"go-vsr/internal/sim"
	"go-vsr/internal/vsr"
)

const (
	ClockInterval sim.Time = 1
	ReplicaRetry  sim.Time = 10
	ClientRetry   sim.Time = 30
)

// Cluster owns the participants, local timers, and independent checker.
type Cluster struct {
	Runner   sim.Runner
	Replicas [vsr.ReplicaCount]*vsr.Replica
	Client   client.Client
	Checker  checker.Checker
	Stopped  [vsr.ReplicaCount]bool

	clock [vsr.ReplicaCount]sim.TimerToken
	retry [vsr.ClientEndpoint + 1]sim.TimerToken
	input [vsr.ClientEndpoint + 1]vsr.Message
}

func Endpoint(id int) sim.Endpoint { return sim.Endpoint(strconv.Itoa(id)) }

func New(deliver func(int, sim.Event)) *Cluster {
	c := new(Cluster)
	for id := range c.Replicas {
		c.Replicas[id] = vsr.New(id)
	}
	for id := 0; id <= vsr.ClientEndpoint; id++ {
		c.Runner.Register(Endpoint(id), func(e sim.Event) { deliver(id, e) })
	}
	return c
}

func (c *Cluster) StartClocks() {
	for id := range c.Replicas {
		c.ArmClock(id)
	}
}

func (c *Cluster) ArmClock(id int) {
	c.clock[id] = c.Runner.Arm(Endpoint(id), "clock", ClockInterval)
}

// Crash cancels local timers. Already-scheduled network traffic can still arrive.
func (c *Cluster) Crash(id int) {
	c.Stopped[id] = true
	c.Runner.Cancel(Endpoint(id), c.retry[id])
	c.Runner.Cancel(Endpoint(id), c.clock[id])
}

// Restart replaces the replica and resets only its local checker progress.
func (c *Cluster) Restart(id int, nonce uint64) []vsr.Effect {
	replica, effects := vsr.NewRecovering(id, nonce)
	c.Replicas[id] = replica
	c.Checker.Restart(id)
	c.Stopped[id] = false
	c.ArmClock(id)
	return effects
}

// CheckState compares replicas at the same applied position.
func (c *Cluster) CheckState() error {
	for id, replica := range c.Replicas {
		state := replica.State()
		if state.Applied > state.Commit || state.Commit > state.Op {
			return fmt.Errorf("invalid counters r%d", id)
		}
		for peer := id + 1; peer < vsr.ReplicaCount; peer++ {
			other := c.Replicas[peer]
			if state.Applied == other.State().Applied && !slices.Equal(replica.Snapshot(), other.Snapshot()) {
				return fmt.Errorf("state disagreement at equal applied positions r%d/r%d", id, peer)
			}
		}
	}
	return nil
}

// Step delivers a network message or local timer. Callers rearm clocks after
// handling the returned effects, which preserves the order of queued events.
func (c *Cluster) Step(id int, e sim.Event) (vsr.Message, []vsr.Effect, error) {
	var m vsr.Message
	if e.Kind == sim.Timeout {
		if e.Timer.Name == "clock" {
			return m, c.Replicas[id].AdvanceTime(), nil
		}
		// Runner delivers only the current timer generation.
		m = c.input[id]
	} else if err := json.Unmarshal(e.Payload, &m); err != nil {
		return m, nil, err
	}
	if id == vsr.ClientEndpoint {
		return m, c.Client.Step(m), nil
	}
	return m, c.Replicas[id].Step(m), nil
}

// Apply handles a single effect so callers can record effects in delivery order.
func (c *Cluster) Apply(owner int, effect vsr.Effect, send func(vsr.Message) error) error {
	switch effect.Kind {
	case vsr.SendEffect:
		return send(effect.Message)
	case vsr.ArmEffect:
		delay := ReplicaRetry
		if owner == vsr.ClientEndpoint {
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
