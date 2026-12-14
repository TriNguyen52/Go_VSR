// Package cli records bounded fault campaigns and verifies exact replays.
package cli

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"

	"github.com/TriNguyen52/Go_VSR/internal/campaign"
	"github.com/TriNguyen52/Go_VSR/internal/sim"
	"github.com/TriNguyen52/Go_VSR/internal/vsr"
)

func buildIdentity() (build campaign.Build, err error) {
	path, err := os.Executable()
	if err != nil {
		return campaign.Build{}, err
	}
	f, err := os.Open(path)
	if err != nil {
		return campaign.Build{}, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	hash := sha256.New()
	if _, err = io.Copy(hash, f); err != nil {
		return campaign.Build{}, err
	}
	b := campaign.Build{Revision: "unknown", Toolchain: runtime.Version(), ExecutableSHA256: fmt.Sprintf("%x", hash.Sum(nil))}
	if info, ok := debug.ReadBuildInfo(); ok {
		if info.Main.Version != "" && info.Main.Version != "(devel)" {
			b.Revision = info.Main.Version
		}
		for _, setting := range info.Settings {
			if setting.Key == "vcs.revision" {
				b.Revision = setting.Value
			}
			if setting.Key == "vcs.modified" {
				b.Dirty = setting.Value == "true"
			}
		}
	}
	return b, nil
}

type recordOptions struct {
	seed         uint64
	count        int
	replicas     int
	durable      bool
	ops          int
	faultUntil   int64
	maxTime      int64
	maxEvents    int
	quorum       string
	permanent    string
	observe      int64
	requestLimit int64
	catchUp      int64
	probe        string
	out          string
}

// Run executes the campaign command with the supplied output streams.
func Run(args []string, stdout, stderr io.Writer) error {
	flags := flag.NewFlagSet("vsr-campaign", flag.ContinueOnError)
	flags.SetOutput(stderr)
	var options recordOptions
	defaults := campaign.Default(1)
	quorum := campaign.DefaultQuorum(nil, campaign.Stopped)
	flags.Uint64Var(&options.seed, "seed", 1, "first master seed (four independent streams are derived)")
	flags.IntVar(&options.count, "seeds", 1, "number of consecutive seeds")
	flags.IntVar(&options.replicas, "replicas", vsr.ReplicaCount, "number of replicas in the fixed group (odd, at least three)")
	flags.BoolVar(&options.durable, "durable", false, "use a separate synced disk log for each replica and reopen it on restart")
	flags.IntVar(&options.ops, "operations", defaults.Operations, "logical operations per seed in full-heal mode, or during the quorum fault prefix")
	flags.Int64Var(&options.faultUntil, "fault-until", int64(defaults.FaultUntil), "virtual time when the random fault phase ends")
	flags.Int64Var(&options.maxTime, "max-time", int64(defaults.MaxTime), "total virtual-time limit per seed")
	flags.IntVar(&options.maxEvents, "max-events", defaults.MaxEvents, "total dequeued-event limit per seed")
	flags.StringVar(&options.quorum, "quorum", "", "comma-separated healthy replica IDs or matrix for all quorum and fault combinations")
	flags.StringVar(&options.permanent, "permanent-fault", "", "fault outside a named quorum: stopped (default), isolated, send-only, receive-only")
	flags.Int64Var(&options.observe, "observe", int64(quorum.Observe), "quorum observation window in virtual ticks")
	flags.Int64Var(&options.requestLimit, "request-limit", int64(quorum.RequestLimit), "maximum request wait in quorum mode in virtual ticks")
	flags.Int64Var(&options.catchUp, "catch-up-limit", int64(quorum.CatchUpLimit), "virtual ticks allowed for the healthy quorum to catch up after observation")
	flags.StringVar(&options.probe, "probe", "", "three-replica send-only regression: stall or baseline")
	flags.StringVar(&options.out, "out", "campaign-traces", "directory for success and failure JSON journals")
	replay := flags.String("replay", "", "replay one journal with this exact executable")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected argument %q", flags.Arg(0))
	}
	build, err := buildIdentity()
	if err != nil {
		return err
	}
	if *replay != "" {
		return replayTrace(*replay, build, stdout)
	}
	return recordCampaigns(options, build, stdout, stderr)
}

func (options recordOptions) scenarios() ([]campaign.QuorumConfig, error) {
	if options.count < 1 || uint64(options.count-1) > ^uint64(0)-options.seed {
		return nil, fmt.Errorf("invalid seed range")
	}
	if options.probe != "" && (options.quorum != "" || options.permanent != "" || (options.probe != "stall" && options.probe != "baseline")) {
		return nil, fmt.Errorf("use -probe stall or -probe baseline by itself")
	}
	membership, err := vsr.NewMembership(options.replicas)
	if err != nil {
		return nil, err
	}
	if options.probe != "" && options.replicas != vsr.ReplicaCount {
		return nil, fmt.Errorf("the fixed probe requires three replicas")
	}
	return quorumCases(membership, options.quorum, options.permanent)
}

type campaignCase struct {
	name   string
	config campaign.Config
}

// Construct one case at a time so the seed count does not determine memory usage.
func (options recordOptions) plan(current uint64, scenario campaign.QuorumConfig) campaignCase {
	config := campaign.Default(current)
	config.Replicas = options.replicas
	config.Operations, config.FaultUntil = options.ops, sim.Time(options.faultUntil)
	name := fmt.Sprintf("seed-%d", current)
	if options.probe != "" {
		config = campaign.StallProbe(current, options.probe == "baseline")
		name += "-probe-" + options.probe
	} else if options.quorum != "" {
		scenario.Observe, scenario.RequestLimit, scenario.CatchUpLimit = sim.Time(options.observe), sim.Time(options.requestLimit), sim.Time(options.catchUp)
		config.Quorum = &scenario
		name += fmt.Sprintf("%s-%s", quorumName(scenario.Healthy), scenario.Fault)
	}
	config.Durable = options.durable
	if options.replicas != vsr.ReplicaCount {
		name += fmt.Sprintf("-replicas-%d", options.replicas)
	}
	if options.durable {
		name += "-durable"
	}
	config.MaxTime, config.MaxEvents = sim.Time(options.maxTime), options.maxEvents
	return campaignCase{name: name, config: config}
}

func quorumName(ids []int) string {
	if len(ids) == 2 {
		return fmt.Sprintf("-pair-%d%d", ids[0], ids[1])
	}
	var name strings.Builder
	name.WriteString("-quorum")
	for _, id := range ids {
		fmt.Fprintf(&name, "-%d", id)
	}
	return name.String()
}

func quorumCases(membership vsr.Membership, healthy, fault string) ([]campaign.QuorumConfig, error) {
	switch healthy {
	case "":
		if fault != "" {
			return nil, fmt.Errorf("-permanent-fault requires a named healthy quorum")
		}
		return []campaign.QuorumConfig{{}}, nil
	case "matrix":
		if fault != "" {
			return nil, fmt.Errorf("matrix runs all permanent faults")
		}
		return campaign.QuorumMatrix(membership), nil
	default:
		var ids []int
		for value := range strings.SplitSeq(healthy, ",") {
			id, err := strconv.Atoi(value)
			if err != nil {
				return nil, fmt.Errorf("invalid replica ID %q", value)
			}
			ids = append(ids, id)
		}
		if fault == "" {
			fault = string(campaign.Stopped)
		}
		return []campaign.QuorumConfig{campaign.DefaultQuorum(ids, campaign.PermanentFault(fault))}, nil
	}
}

func recordCampaigns(options recordOptions, build campaign.Build, stdout, stderr io.Writer) error {
	scenarios, err := options.scenarios()
	if err != nil {
		return err
	}
	var stats summary
	for n := 0; n < options.count; n++ {
		seed := options.seed + uint64(n)
		for _, scenario := range scenarios {
			c := options.plan(seed, scenario)
			trace, runErr := campaign.Run(c.config, build)
			if trace == nil {
				return runErr
			}
			path := filepath.Join(options.out, c.name+".json")
			if err := os.MkdirAll(options.out, 0o700); err != nil {
				return err
			}
			if err := writeTrace(path, trace); err != nil {
				return err
			}
			stats.events += trace.Result.Events
			if runErr != nil {
				failure := fmt.Errorf("%s: %w; replay with -replay %q", c.name, runErr, path)
				if options.quorum != "matrix" {
					return failure
				}
				stats.recordFailure(runErr)
				if _, err := fmt.Fprintln(stderr, failure); err != nil {
					return err
				}
				continue
			}
			stats.passed++
			if err := c.printResult(stdout, seed, trace.Result, path); err != nil {
				return err
			}
		}
	}
	return stats.print(stdout, options)
}

func writeTrace(path string, trace *campaign.Trace) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if errors.Is(err, os.ErrExist) {
		return fmt.Errorf("trace %q already exists; choose a new output directory: %w", path, err)
	}
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(file)
	encoder.SetIndent("", "  ")
	if err := errors.Join(encoder.Encode(trace), file.Close()); err != nil {
		return fmt.Errorf("write trace %q: %w", path, errors.Join(err, os.Remove(path)))
	}
	return nil
}

type summary struct{ events, passed, failed, ineligible int }

func (s *summary) recordFailure(err error) {
	if errors.Is(err, campaign.ErrQuorumUnavailable) {
		s.ineligible++
	} else {
		s.failed++
	}
}

func (c campaignCase) printResult(stdout io.Writer, seed uint64, result campaign.Result, path string) error {
	var err error
	if c.config.Quorum == nil {
		_, err = fmt.Fprintf(stdout, "seed=%d completed=%d/%d events=%d time=%d digest=%s trace=%s\n", seed, result.Completed, c.config.Operations, result.Events, result.Time, result.TraceSHA256, path)
	} else {
		_, err = fmt.Fprintf(stdout, "%s completed=%d fresh=%d longest-wait=%d events=%d time=%d digest=%s trace=%s\n", c.name, result.Completed, result.Quorum.FreshCompleted, result.Quorum.LongestWait, result.Events, result.Time, result.TraceSHA256, path)
	}
	return err
}

func (s summary) print(stdout io.Writer, options recordOptions) error {
	if options.quorum != "" || options.probe != "" {
		if _, err := fmt.Fprintf(stdout, "quorum campaign: passed=%d failed=%d ineligible=%d events=%d\n", s.passed, s.failed, s.ineligible, s.events); err != nil {
			return err
		}
		if s.failed+s.ineligible != 0 {
			return fmt.Errorf("quorum campaign did not pass every case")
		}
	} else {
		_, err := fmt.Fprintf(stdout, "campaign passed: seeds=%d operations/seed=%d events=%d fault-until=%d max-time=%d max-events=%d\n", options.count, options.ops, s.events, options.faultUntil, options.maxTime, options.maxEvents)
		return err
	}
	return nil
}

func replayTrace(path string, build campaign.Build, stdout io.Writer) (err error) {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	var trace campaign.Trace
	decoder := json.NewDecoder(f)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&trace); err != nil {
		return fmt.Errorf("decode trace %q: %w", path, err)
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return fmt.Errorf("invalid trailing trace data")
	}
	result, err := campaign.Replay(&trace, build)
	if err != nil {
		if result != nil && trace.Failure == err.Error() {
			_, writeErr := fmt.Fprintf(stdout, "replay identical: reproduced failure time=%d events=%d digest=%s\n", result.Result.Time, result.Result.Events, result.Result.TraceSHA256)
			return errors.Join(err, writeErr)
		}
		return err
	}
	_, err = fmt.Fprintf(stdout, "replay identical: completed=%d events=%d time=%d digest=%s\n", result.Result.Completed, result.Result.Events, result.Result.Time, result.Result.TraceSHA256)
	return err
}
