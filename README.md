# Viewstamped Replication in Go

This project implements **Viewstamped Replication (VSR)** through a key-value store supporting `Put` (set a value), `Add` (increase or decrease it), and `Get` (read it). A missing key reads as zero. Adding beyond the integer's limits returns an error without changing the data.

## Try it

Install Go **1.27.3 or later**. CI tests the minimum version on Linux and Windows. From the repository root, run

```powershell
go test ./...
```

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
| Normal reads and writes | Three replicas record requests in order; the primary waits for a quorum before executing and replying. |
| Lost requests, acknowledgments, or replies | The client and replicas retry. Repeating the same request number returns the saved result instead of executing it again. |
| Duplicate or out-of-order messages | Duplicate messages do not repeat an operation. A backup fills its log gap before acknowledging the later entry. Within a view, the primary sends only the missing suffix and its boundary entry. |
| A slow or disconnected backup | The other two replicas can continue. The lagging backup catches up later. |
| A primary that stops or becomes unreachable | Local timeouts start a change of primary. The connected pair can resume service, preserving committed work. |
| The next primary is also unreachable | Further timeouts move to later views until a suitable primary and quorum can communicate. |
| No communicating quorum | New requests remain unfinished. |

A missing reply does **not** mean a request failed. For example, an `Add` may
commit just before the primary stops. The client keeps the same request number
when retrying, allowing the new primary to return the existing result.

## Assumptions and current limits

The current failures are stopped replicas and messages that are delayed, lost, duplicated, or reordered. Sender identities are trusted. Corrupted data are not considered.


**Crash recovery is implemented (M8).** A restarted replica begins empty and cannot vote until both survivors respond, including the primary of the highest reported view. At most one replica may be crashed or recovering at a time. Losing all volatile copies remains unsupported; there is no disk persistence. The single client stays alive and keeps increasing request numbers.

## Recovery demonstration

```powershell
go test ./tests -run '^TestRecoveryDemo$' -count=1 -v
```

![Recovery protocol sequence](docs/recovery.svg)

See [recovery protocol details](docs/recovery.md) for nonce handling, timer fencing, and the failure budget.

## Seeded fault campaigns and replay (M9)

Build once, record a run, and replay it using the same executable:

```powershell
go build -o artifacts/vsr-campaign.exe ./cmd/vsr-campaign
./artifacts/vsr-campaign.exe -seed 7 -out campaign-traces
./artifacts/vsr-campaign.exe -replay campaign-traces/seed-7.json

# A small campaign: 25 seeds, 20 logical operations per seed.
./artifacts/vsr-campaign.exe -seed 1 -seeds 25 -operations 20 -out campaign-traces
```

Each run records its build, configuration, four independent seeds, fault decisions,
and delivered boundaries. After virtual time 200, links heal, stopped replicas
restart, and requests must finish within 5,000 total virtual time units and
100,000 dequeued events. Incomplete runs fail and retain their journal. Replay
checks the recorded decisions, effects, event order, final state, and trace digest;
an incompatible executable or divergent trace fails explicitly.

See [M9 details and failure diagnostics](M9.md) for limits, regression scenarios,
and commands. This remains one client with one outstanding request.

## Files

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
- **Add a network fault.** Start with a scripted case in the [network fault lab](tests/network_lab_test.go). To add a seeded fault, work in [`internal/campaign`](internal/campaign) and verify that a recorded run replays.

Put tests of exported behavior in [`tests/`](tests) and fixtures in [`tests/testdata/`](tests/testdata). Tests and benchmarks that need unexported names live beside the package they exercise. Before opening a pull request, format changed Go files with `gofmt` and run `go vet ./...` and `go test ./...`.

The [runnable campaign example](tests/campaign_example_test.go) submits one operation. To compare catch-up from an empty log with catch-up when just one entry is missing, run

```sh
go test ./internal/vsr -run '^$' -bench '^BenchmarkStateTransfer$' -benchmem
```


