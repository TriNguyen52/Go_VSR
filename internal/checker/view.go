package checker

import (
	"fmt"
	"reflect"

	"github.com/TriNguyen52/Go_VSR/internal/vsr"
)

func (c *Checker) view(o vsr.Observation) error {
	if !c.membership.Contains(o.Replica) || o.State.Op != uint64(len(o.Entries)) || o.State.Commit > o.State.Op {
		return fmt.Errorf("invalid view observation")
	}
	if o.Kind == vsr.Selected {
		seen := make([]bool, c.membership.Size())
		winner := -1
		var commit uint64
		for i, m := range o.Reports {
			if !c.membership.Contains(m.From) || seen[m.From] || m.View != o.State.View || m.LastNormalView >= m.View || m.TransferBase != 0 || m.Op != uint64(len(m.Entries)) || m.Commit > m.Op {
				return fmt.Errorf("invalid selection report")
			}
			seen[m.From] = true
			commit = max(commit, m.Commit)
			if winner < 0 || m.LastNormalView > o.Reports[winner].LastNormalView || (m.LastNormalView == o.Reports[winner].LastNormalView && m.Op > o.Reports[winner].Op) {
				winner = i
			}
		}
		if len(o.Reports) < c.membership.Quorum() || o.State.Commit != commit || !reflect.DeepEqual(o.Entries, o.Reports[winner].Entries) {
			return fmt.Errorf("incorrect history selection")
		}
	}
	for i, commit := range c.history {
		if commit.view >= o.State.View {
			continue
		}
		if i >= len(o.Entries) || o.Entries[i].Command != commit.command || o.Entries[i].RequestID != commit.requestID {
			return fmt.Errorf("installation omits committed history at %d", i+1)
		}
	}
	return nil
}
