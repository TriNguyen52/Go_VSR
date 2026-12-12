package vsr

import (
	"strconv"
	"testing"
)

func BenchmarkStateTransfer(b *testing.B) {
	for _, size := range []int{100, 10000} {
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			primary := New(0)
			primary.log = make([]entry, size)
			for i := range primary.log {
				primary.log[i].requestID = uint64(i + 1)
			}
			primary.state.Op = uint64(size)
			primary.state.Commit = uint64(size)
			primary.state.Applied = uint64(size)
			for _, scenario := range []struct {
				name    string
				base    uint64
				entries int
			}{
				{name: "full", entries: size},
				{name: "one-missing", base: uint64(size - 2), entries: 2},
			} {
				b.Run(scenario.name, func(b *testing.B) {
					fetch := Message{Kind: FetchState, From: 1, To: 0, TransferID: 1, TransferBase: scenario.base}
					effects := primary.Step(fetch)
					if len(effects) != 1 || effects[0].Message.Kind != StateTransfer || len(effects[0].Message.Entries) != scenario.entries {
						b.Fatalf("expected a state transfer of %d entries", scenario.entries)
					}
					b.ReportAllocs()
					for b.Loop() {
						primary.Step(fetch)
					}
				})
			}
		})
	}
}
