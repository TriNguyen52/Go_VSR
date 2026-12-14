// Package checker checks that replicas commit the same commands in the same order and run each command only after it is committed.
package checker

import (
	"fmt"
	"math/big"

	"github.com/TriNguyen52/Go_VSR/internal/kv"
	"github.com/TriNguyen52/Go_VSR/internal/vsr"
)

type progress struct {
	commit, applied uint64
	values          map[string]int64
}

type commitment struct {
	command   kv.Command
	requestID uint64
	view      uint64
	result    kv.Result
}

// Checker remembers committed commands and checks each replica's results.
type Checker struct {
	history         []commitment
	committedValues map[string]int64
	positions       map[uint64]uint64 // Request identity -> unique committed position.
	membership      vsr.Membership
	replicas        []progress
}

// New creates a checker for a configured group. The zero value checks the default group.
func New(membership vsr.Membership) Checker { return Checker{membership: membership} }

func (c *Checker) progress(id int) *progress {
	if c.replicas == nil {
		c.replicas = make([]progress, c.membership.Size())
	}
	return &c.replicas[id]
}

// CheckReply validates the client's result against independently evaluated
// committed order, including delayed replies from an earlier view.
func (c *Checker) CheckReply(m vsr.Message) error {
	if m.Kind != vsr.Reply || m.Op == 0 || m.Commit < m.Op || m.Op > uint64(len(c.history)) || c.history[m.Op-1].requestID != m.RequestID {
		return fmt.Errorf("reply does not identify committed work: %+v", m)
	}
	want := c.history[m.Op-1].result
	if m.Result != want {
		return fmt.Errorf("reply result at %d: got %+v want %+v", m.Op, m.Result, want)
	}
	return nil
}

// Restart forgets only a crashed process's local progress, retaining global
// committed history so reconstruction is still checked against prior results.
func (c *Checker) Restart(id int) {
	if !c.membership.Contains(id) {
		panic("checker: invalid replica")
	}
	*c.progress(id) = progress{}
}

// Observe checks one commit or execution reported by a replica.
// View observations additionally check selection and installed history.
func (c *Checker) Observe(o vsr.Observation) error {
	if o.Kind == vsr.Selected || o.Kind == vsr.Installed {
		return c.view(o)
	}
	if !c.membership.Contains(o.Replica) ||
		o.State.Applied > o.State.Commit || o.State.Commit > o.State.Op || o.Index == 0 || o.RequestID == 0 {
		return fmt.Errorf("invalid observation: %+v", o)
	}
	p := c.progress(o.Replica)
	switch o.Kind {
	case vsr.Committed:
		if o.Index != p.commit+1 || o.State.Commit != o.Index || o.State.Applied != p.applied {
			return fmt.Errorf("commit order: %+v", o)
		}
		if index, ok := c.positions[o.RequestID]; ok && index != o.Index {
			return fmt.Errorf("request %d committed at multiple positions", o.RequestID)
		}
		if o.Index <= uint64(len(c.history)) {
			old := &c.history[o.Index-1]
			if old.command != o.Command || old.requestID != o.RequestID {
				return fmt.Errorf("conflicting commitment at %d", o.Index)
			}
			old.view = min(old.view, o.State.View)
		} else {
			// Commit order guarantees the new position immediately follows history.
			if c.positions == nil {
				c.positions = make(map[uint64]uint64)
				c.committedValues = make(map[string]int64)
			}
			c.history = append(c.history, commitment{
				command: o.Command, requestID: o.RequestID, view: o.State.View,
				result: reference(c.committedValues, o.Command),
			})
			c.positions[o.RequestID] = o.Index
		}
		p.commit = o.Index
	case vsr.Applied:
		if o.Index > uint64(len(c.history)) || o.Index != p.applied+1 || o.Index > p.commit ||
			o.State.Applied != o.Index || o.State.Commit != p.commit {
			return fmt.Errorf("application before commit or out of order: %+v", o)
		}
		committed := c.history[o.Index-1]
		if committed.command != o.Command || committed.requestID != o.RequestID {
			return fmt.Errorf("application differs from commitment: %+v", o)
		}
		if p.values == nil {
			p.values = make(map[string]int64)
		}
		want := reference(p.values, committed.command)
		if want != o.Result {
			return fmt.Errorf("result at %d: got %+v want %+v", o.Index, o.Result, want)
		}
		p.applied = o.Index
	default:
		return fmt.Errorf("unknown transition %q", o.Kind)
	}
	return nil
}

// reference computes the expected result using a separate key-value map.
func reference(values map[string]int64, command kv.Command) kv.Result {
	switch command.Op {
	case kv.Get:
		return kv.Result{Value: values[command.Key]}
	case kv.Put:
		values[command.Key] = command.Value
	case kv.Add:
		sum := new(big.Int).Add(big.NewInt(values[command.Key]), big.NewInt(command.Value))
		if !sum.IsInt64() {
			return kv.Result{Error: kv.ErrOverflow}
		}
		values[command.Key] = sum.Int64()
	default:
		return kv.Result{Error: kv.ErrInvalidOperation}
	}
	return kv.Result{Value: values[command.Key]}
}
