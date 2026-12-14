package vsr

import "fmt"

// ReplicaCount describes the default three-member group.
const ReplicaCount = 3

// ClientEndpoint is the client ID in the default three-replica group.
const ClientEndpoint = ReplicaCount

// Membership describes a fixed group whose replica IDs start at zero.
// Its zero value selects the original three-member group.
type Membership struct{ size int }

// NewMembership validates the size of a fixed replica group.
func NewMembership(size int) (Membership, error) {
	if size < 3 || size%2 == 0 || size == int(^uint(0)>>1) {
		return Membership{}, fmt.Errorf("vsr: membership requires an odd replica count of at least three")
	}
	return Membership{size: size}, nil
}

// Size returns the number of replicas.
func (m Membership) Size() int {
	if m.size == 0 {
		return ReplicaCount
	}
	return m.size
}

// Contains reports whether id identifies a replica.
func (m Membership) Contains(id int) bool { return id >= 0 && id < m.Size() }

// Quorum returns the smallest majority.
func (m Membership) Quorum() int { return m.Size()/2 + 1 }

// Client returns the endpoint immediately after the replica IDs.
func (m Membership) Client() int { return m.Size() }

// Primary rotates leadership by view number.
func (m Membership) Primary(view uint64) int { return int(view % uint64(m.Size())) }
