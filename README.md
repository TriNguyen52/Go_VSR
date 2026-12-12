# Viewstamped Replication in Go

This project implements **Viewstamped Replication (VSR)** through a key-value store supporting `Put` (set a value), `Add` (increase or decrease it), and `Get` (read it). The simulator defaults to three replicas and can run a five-replica group with optional disk-backed logs. A missing key reads as zero. Adding beyond the integer's limits returns an error without changing the data.

## Try it

Install Go **1.27.3 or later**. The simulator and tests use the Go standard library and run with no external services. CI runs on Linux and Windows.

```sh
git clone https://github.com/TriNguyen52/Go_VSR.git
cd Go_VSR
go test ./...
go run ./cmd/vsr-campaign -seed 7 -out campaign-traces/quickstart
```

The last command simulates a fault campaign and writes `campaign-traces/quickstart/seed-7.json`. Use a fresh output directory when recording the same seed again.

Run these demonstrations with verbose output to see the replicas' progress:

```powershell
# One Add request, with no network faults.
go test ./tests -run '^TestNetworkLab$/baseline$' -count=1 -v

# Lose the reply, stop the primary, and retry without adding twice.
go test ./tests -run '^TestAutomaticFailoverAmbiguousOutcome$' -count=1 -v

# Separate the primary from the other replicas, then restore communication.
go test ./tests -run '^TestNetworkLab$/partition-heal$' -count=1 -v
```

The first demonstration ends with `x=1` on all three copies. The second shows that a retried `Add(x,1)` returns 1, and a new, separate `Add(x,1)` returns 2. The third shows the two connected copies continuing, then the old primary catching up after communication returns.

For more experiments, see the [network fault lab](docs/network-lab.md).

## What currently works

| Situation | Implemented behavior |
|---|---|
| Normal reads and writes | Replicas record requests in order. The primary needs two votes in a three-replica group or three votes in a five-replica group before executing and replying. |
| Lost requests, acknowledgments, or replies | The client and replicas retry. Repeating the same request number returns the saved result instead of executing it again. |
| Duplicate or out-of-order messages | Duplicate messages do not repeat an operation. A backup fills its log gap before acknowledging the later entry. Within a view, the primary sends only the missing suffix and its boundary entry. |
| Slow or disconnected replicas | A communicating majority can continue. Lagging replicas catch up later. |
| A primary that stops or becomes unreachable | Local timeouts start a view change. A connected majority can resume service and preserve committed work. |
| The next primary is also unreachable | Further timeouts move to later views until a suitable primary and quorum can communicate. |
| No communicating quorum | New requests remain unfinished. |

A missing reply does **not** mean a request failed. For example, an `Add` may
commit just before the primary stops. The client keeps the same request number
when retrying, allowing the new primary to return the existing result.

## Assumptions and current limits

The current failures are stopped replicas and messages that are delayed, lost, duplicated, or reordered. Sender identities are trusted. Corrupted data are not considered.


In memory-only mode, a restarted replica begins empty and cannot vote until a majority of peers responds, including the primary of the highest reported view. The volatile recovery budget is one stopped or recovering replica out of three, or two out of five. The simulator has one client with one outstanding request. The membership is fixed at startup.

## Recovery demonstration

```powershell
go test ./tests -run '^TestRecoveryDemo$' -count=1 -v
```

![Recovery protocol sequence](docs/recovery.svg)

See [recovery protocol details](docs/recovery.md) for nonce handling, timer fencing, and the failure budget.

## Five replicas and disk recovery

```powershell
# Five replicas with a quorum of three
go run ./cmd/vsr-campaign -replicas 5 -out campaign-traces/five

# Use a separate disk-backed write-ahead log for each simulated replica
go run ./cmd/vsr-campaign -replicas 5 -durable -out campaign-traces/five-durable

# Lose a committed reply, restart all five replicas, and retry the same Add
go test ./internal/campaign -run '^TestFiveReplicaDurableRestart$' -count=1 -v
```

Durable replicas sync prepared entries, view state, and commit positions before exposing the corresponding protocol effects. During restart, each replica replays its committed prefix into the key-value store, restores the cached request results, and moves into a new view with any prepared suffix intact. The simulator creates one temporary directory per durable campaign, reopens the same files during replica restarts, and removes the directory at the end. A campaign replay starts from a fresh set of files.

## Seeded fault campaigns and replay

Build once, record a run, and replay it using the same executable:

```powershell
go build -o artifacts/vsr-campaign.exe ./cmd/vsr-campaign
./artifacts/vsr-campaign.exe -seed 7 -out campaign-traces
./artifacts/vsr-campaign.exe -replay campaign-traces/seed-7.json

# A small campaign: 25 seeds, 20 logical operations per seed.
./artifacts/vsr-campaign.exe -seed 1 -seeds 25 -operations 20 -out campaign-traces/batch
```

Each run records its build, configuration, four independent seeds, fault decisions,
and delivered boundaries. After virtual time 200, links heal, stopped replicas
restart, and requests must finish within 5,000 total virtual time units and
100,000 dequeued events. Incomplete runs fail and retain their journal. Replay
checks the recorded decisions, effects, event order, final state, and trace digest;
an incompatible executable or divergent trace fails explicitly.
Recording preserves existing journals. Use a new output directory when rerunning
a seed with the same trace filename.

## Quorum liveness campaigns

Quorum mode runs the seeded fault phase, then gives the chosen majority and the
client reliable one-tick delivery. The remaining replicas stay stopped, isolated,
send-only, or receive-only. Messages already in flight keep their scheduled
arrival time and are dropped if their direction is blocked at delivery.

```powershell
go build -o artifacts/vsr-campaign.exe ./cmd/vsr-campaign

# Run all 12 cases for three replicas from a fresh cluster.
./artifacts/vsr-campaign.exe -seed 1 -quorum matrix -fault-until 0

# Run all 40 cases for five replicas from a fresh cluster.
./artifacts/vsr-campaign.exe -replicas 5 -seed 1 -quorum matrix -fault-until 0

# Run a seeded fault phase before keeping replica 2 stopped.
./artifacts/vsr-campaign.exe -seed 1 -quorum '0,1' -permanent-fault stopped

# Compare the fault-free control with the one-way fault regression.
./artifacts/vsr-campaign.exe -probe baseline
./artifacts/vsr-campaign.exe -probe stall
./artifacts/vsr-campaign.exe -replay campaign-traces/seed-1-probe-stall.json
```

The workload carries its outstanding request across the transition and submits
fresh requests for 500 ticks by default. A request may wait up to 200 ticks
after submission or the transition, whichever came later. All healthy replicas
must apply all completed work by 200 ticks after the observation window. Use
`-observe`, `-request-limit`, and `-catch-up-limit` to set these budgets.
The fixed probe starts its first request at tick 100 and uses a 70-tick request
limit. Replica 2 can send but cannot receive. The healthy replicas require a return path before acting on its higher-view requests, so the workload can continue.

The selected majority must be running and recovered when the seeded phase
ends. Link-fault cases also need the remaining replicas to be running. The matrix reports
ineligible cases separately, saves their journals, and exits unsuccessfully if
any case fails or is ineligible. Use `-fault-until 0` to exercise every case from
a fresh cluster. Matrix journals include the seed, quorum members, and fault in the
filename. Replay uses the original executable and returns the original failure
status when it reproduces a failed run.

## Files

The [code walkthrough](docs/code-walkthrough.md) follows a request from the CLI through the replica and shows which tests to read alongside each protocol path.

| Location | Purpose |
|---|---|
| [`internal/kv`](internal/kv) | The integer key-value store and command behavior. |
| [`internal/vsr`](internal/vsr) | Replication, catch-up, view changes, and local timeouts. |
| [`internal/client`](internal/client) | Request numbering, retries, and reply handling. |
| [`internal/sim`](internal/sim) | Virtual-time event delivery, timers, and traces. |
| [`internal/vsrsim`](internal/vsrsim) | Shared adapter for protocol effects, local timers, and replica restarts. |
| [`internal/checker`](internal/checker) | Independent checks of history and application results. |
| [`internal/campaign`](internal/campaign) | Seeded fault generation, healing, journals, and checked replay. |
| [`cmd/vsr-campaign`](cmd/vsr-campaign) | Campaign and replay command. |
| [`tests`](tests) | Tests and runnable examples that use exported APIs, plus recorded fixtures. |

## Extend the simulator

- **Add a KV command.** Implement it in [`internal/kv`](internal/kv) and update the independent reference model in [`internal/checker`](internal/checker).
- **Change the replication protocol.** Start in [`internal/vsr`](internal/vsr). Run the relevant scenario test, then the full test suite, which includes recorded regression traces.
- **Add a network fault.** Start with a scripted case in the [network fault lab](docs/network-lab.md). To add a seeded fault, work in [`internal/campaign`](internal/campaign) and verify that a recorded run replays.

Put tests of exported behavior in [`tests/`](tests) and fixtures in [`tests/testdata/`](tests/testdata). Tests and benchmarks that need unexported names live beside the package they exercise. Before opening a pull request, format changed Go files with `gofmt` and run `go vet ./...` and `go test ./...`.

The [runnable campaign example](tests/campaign_example_test.go) submits one operation. To compare catch-up from an empty log with catch-up when just one entry is missing, run

```sh
go test ./internal/vsr -run '^$' -bench '^BenchmarkStateTransfer$' -benchmem
```


