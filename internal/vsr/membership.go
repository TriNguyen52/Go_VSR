package vsr

import "fmt"

// ReplicaCount and ClientEndpoint describe the default three-member group.
const ReplicaCount = 3
const ClientEndpoint = ReplicaCount

// Membership describes a fixed group whose replica IDs start at zero.
// Its zero value selects the original three-member group.
type Membership struct{ size int }

func NewMembership(size int) (Membership, error) {
	if size < 3 || size%2 == 0 || size == int(^uint(0)>>1) {
		return Membership{}, fmt.Errorf("vsr: membership requires an odd replica count of at least three")
	}
	return Membership{size: size}, nil
}

func (m Membership) Size() int {
	if m.size == 0 {
		return ReplicaCount
	}
	return m.size
}

func (m Membership) Contains(id int) bool    { return id >= 0 && id < m.Size() }
func (m Membership) Quorum() int             { return m.Size()/2 + 1 }
func (m Membership) Client() int             { return m.Size() }
func (m Membership) Primary(view uint64) int { return int(view % uint64(m.Size())) }
