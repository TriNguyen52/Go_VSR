# Viewstamped Replication in Go

This project simulates three replicas of a key-value store on one laptop. It uses **Viewstamped Replication (VSR)** to keep the copies in sync when messages get lost or a replica crashes.

## Run the demo

Install [Go 1.27.3 or later](https://go.dev/dl/) and Git. Everything runs locally in one process.

```sh
git clone https://github.com/TriNguyen52/Go_VSR.git
cd Go_VSR
go test ./tests -run TestAutomaticFailoverAmbiguousOutcome -v -count=1
```

The client adds 1 to `x`, but the reply gets lost and the primary crashes. Watch the client retry with a new primary. The retry returns **1** because the first request already succeeded. A second, separate addition returns **2**.

## Try a simulation with random failures

```sh
go run ./cmd/vsr-campaign -seed 7
```

Look for `completed=20/20` and `campaign passed`. The simulator saves the run to `campaign-traces/seed-7.json`. Use a different seed for another run so the existing file stays intact.

Run all tests with `go test ./...`.

For more examples, see the [network fault lab](docs/network-lab.md), [recovery demo](docs/recovery.md), and [code walkthrough](docs/code-walkthrough.md).
