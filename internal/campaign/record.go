// Package campaign hosts the real VSR core in bounded, repeatable fault searches.
package campaign

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"

	"github.com/TriNguyen52/Go_VSR/internal/kv"
	"github.com/TriNguyen52/Go_VSR/internal/sim"
	"github.com/TriNguyen52/Go_VSR/internal/vsr"
	"github.com/TriNguyen52/Go_VSR/internal/vsrsim"
)

// Seeds separates the four deterministic random streams.
type Seeds struct{ Workload, Network, Crashes, Nonces uint64 }

// stream is SplitMix64: a specified, local stream independent of Go's global RNG.
// Its output permutation also supplies nonrepeating recovery nonces (skip zero).
type stream uint64

func (s *stream) next() uint64 {
	*s += 0x9e3779b97f4a7c15
	z := uint64(*s)
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

// SeedsFrom derives independent stream seeds from a master seed.
func SeedsFrom(seed uint64) Seeds {
	s := stream(seed)
	return Seeds{s.next(), s.next(), s.next(), s.next()}
}

// Config specifies a bounded run. Initial membership, view, empty stores, timer cadence and delay rules are
// fixed by Version. All variable workload and execution limits are explicit.
type Config struct {
	Durable             bool `json:",omitempty"`
	Replicas            int  `json:",omitempty"`
	Seeds               Seeds
	Operations          int
	FaultUntil, MaxTime sim.Time
	MaxEvents           int
	Quorum              *QuorumConfig `json:",omitempty"`
}

// Default returns a full-heal campaign for seed.
func Default(seed uint64) Config {
	return Config{Seeds: SeedsFrom(seed), Operations: 20, FaultUntil: 200, MaxTime: 5000, MaxEvents: 100000}
}

func (c Config) membership() (vsr.Membership, error) {
	if c.Replicas == 0 {
		return vsr.Membership{}, nil
	}
	return vsr.NewMembership(c.Replicas)
}

const maxOperations = 100_000

// Validate checks limits, group size and quorum settings before a run.
func (c Config) Validate() error {
	switch {
	case c.Operations < 1 || c.Operations > maxOperations:
		return fmt.Errorf("operations must be between 1 and %d, got %d", maxOperations, c.Operations)
	case c.FaultUntil < 0:
		return errors.New("fault-until must be non-negative")
	case c.MaxTime <= c.FaultUntil:
		return errors.New("max-time must exceed fault-until")
	case c.MaxEvents < 1:
		return errors.New("max-events must be positive")
	}
	m, err := c.membership()
	if err != nil {
		return err
	}
	if c.Quorum != nil {
		return c.Quorum.validate(c, m)
	}
	return nil
}

// Version identifies the trace format and deterministic simulation rules.
const Version = "vsr-campaign-3"

const healedDelay sim.Time = 1

// Build identifies the code executing a trace, not just its source commit.
// The CLI supplies the executable digest so uncommitted edits are distinguished.
type Build struct {
	Revision, Toolchain, ExecutableSHA256 string
	Dirty                                 bool
}

// Header identifies the executable and initial conditions required for replay.
type Header struct {
	Version string
	Build   Build
	Config  Config
	Initial Initial
}

// Initial records the fixed topology and empty volatile starting state.
type Initial struct {
	ReplicaIDs                                            []int
	View                                                  uint64
	Primary, Client                                       int
	Empty                                                 bool
	ClockInterval, ReplicaRetry, ClientRetry, HealedDelay sim.Time
}

func initialState(membership vsr.Membership) Initial {
	ids := make([]int, membership.Size())
	for id := range ids {
		ids[id] = id
	}
	return Initial{ReplicaIDs: ids, Client: membership.Client(), Empty: true,
		ClockInterval: vsrsim.ClockInterval, ReplicaRetry: vsrsim.ReplicaRetry, ClientRetry: vsrsim.ClientRetry, HealedDelay: healedDelay}
}

// Entry stores one decision or one observed boundary in execution order.
// Data is owned JSON, so later protocol mutations cannot alter recorded history.
type Entry struct {
	Kind string
	Time sim.Time
	Data json.RawMessage
}

// Result captures the final state even for incomplete runs.
type Result struct {
	Complete                   bool
	Started, Completed, Events int
	Time                       sim.Time
	States                     []vsr.Counters
	Snapshots                  [][]kv.Entry
	TraceSHA256                string
	Quorum                     *QuorumResult `json:",omitempty"`
}

// Trace records an execution and the first failure, if any.
type Trace struct {
	Header  Header
	Entries []Entry
	Result  Result
	Failure string `json:",omitempty"`
}

type journal struct {
	trace    *Trace
	expected *Trace
	position int
	err      error
}

func (j *journal) observe(kind string, at sim.Time, value any) {
	if j.err != nil {
		return
	}
	data, err := json.Marshal(value)
	if err != nil {
		j.err = err
		return
	}
	e := Entry{kind, at, data}
	if j.expected != nil {
		matches := false
		if j.position < len(j.expected.Entries) {
			want := j.expected.Entries[j.position]
			var compact bytes.Buffer
			if json.Compact(&compact, want.Data) == nil {
				want.Data = compact.Bytes()
				matches = reflect.DeepEqual(e, want)
			}
		}
		if !matches {
			j.err = fmt.Errorf("replay divergence at entry %d time=%d kind=%s", j.position, at, kind)
			return
		}
	}
	j.trace.Entries = append(j.trace.Entries, e)
	j.position++
}

// decide consumes recorded choices during replay; it never consults randomness.
func (j *journal) decide(kind string, at sim.Time, target any, generate func()) {
	if j.err != nil {
		return
	}
	if j.expected == nil {
		generate()
	} else {
		if j.position >= len(j.expected.Entries) {
			j.err = fmt.Errorf("replay divergence: missing %s at entry %d", kind, j.position)
			return
		}
		e := j.expected.Entries[j.position]
		if e.Kind != kind || e.Time != at {
			j.err = fmt.Errorf("replay divergence: expected %s time=%d at entry %d", kind, at, j.position)
			return
		}
		if err := json.Unmarshal(e.Data, target); err != nil {
			j.err = fmt.Errorf("replay divergence: invalid %s: %w", kind, err)
			return
		}
	}
	j.observe(kind, at, target)
}

// Run records a bounded campaign. After startup, failures return a diagnostic trace.
func Run(config Config, build Build) (*Trace, error) { return execute(config, build, nil) }

// Replay requires the original build and verifies each decision and the final result.
func Replay(trace *Trace, build Build) (*Trace, error) {
	if trace == nil || trace.Header.Version != Version || trace.Header.Build != build {
		return nil, fmt.Errorf("replay divergence: incompatible simulator version or build")
	}
	membership, err := trace.Header.Config.membership()
	if err != nil {
		return nil, err
	}
	if !reflect.DeepEqual(trace.Header.Initial, initialState(membership)) {
		return nil, fmt.Errorf("replay divergence: invalid initial state")
	}
	return execute(trace.Header.Config, build, trace)
}
