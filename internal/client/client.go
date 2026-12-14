// Package client implements the single, non-crashing client.
package client

import (
	"fmt"
	"math"

	"github.com/TriNguyen52/Go_VSR/internal/kv"
	"github.com/TriNguyen52/Go_VSR/internal/vsr"
)

// Client assigns increasing request numbers. Its zero value uses the default group.
type Client struct {
	membership vsr.Membership
	number     uint64
	pending    bool
	request    vsr.Message
	response   vsr.Message
	view       uint64
}

// New creates a client for the given group.
func New(membership vsr.Membership) Client { return Client{membership: membership} }

// Pending reports whether a request is awaiting a reply.
func (c *Client) Pending() bool { return c.pending }

// Response returns the last accepted reply.
func (c *Client) Response() vsr.Message { return c.response }

// Start refuses to replace outstanding work, including work whose reply is lost.
func (c *Client) Start(command kv.Command) ([]vsr.Effect, error) {
	if c.pending {
		return nil, fmt.Errorf("client: request still pending")
	}
	if c.number == math.MaxUint64 {
		return nil, fmt.Errorf("client: request numbers exhausted")
	}
	c.number++
	c.pending = true
	c.response = vsr.Message{}
	c.request = vsr.Message{Kind: vsr.Request, From: c.membership.Client(), To: c.membership.Primary(c.view), View: c.view, RequestID: c.number, Command: command}
	return c.send(false), nil
}

func (c *Client) send(retry bool) []vsr.Effect {
	effects := []vsr.Effect{{Kind: vsr.SendEffect, Message: c.request}}
	if retry {
		for id := 0; id < c.membership.Size(); id++ {
			if id == c.request.To {
				continue
			}
			m := c.request
			m.To = id
			effects = append(effects, vsr.Effect{Kind: vsr.SendEffect, Message: m})
		}
	}
	return append(effects, vsr.Effect{Kind: vsr.ArmEffect, Message: vsr.Message{
		Kind: vsr.Retry, From: c.membership.Client(), To: c.membership.Client(), RequestID: c.number,
	}})
}

// Step consumes a reply or a local retry timer. Old replies and callbacks cannot
// finish or resend a newer request. Rejection is a protocol error, not a KV result.
func (c *Client) Step(m vsr.Message) []vsr.Effect {
	if !c.pending || m.To != c.membership.Client() || m.RequestID != c.number {
		return nil
	}
	if m.Kind == vsr.Retry && m.From == c.membership.Client() {
		return c.send(true)
	}
	if m.From != c.membership.Primary(m.View) || (m.Kind != vsr.Reply && m.Kind != vsr.Reject) {
		return nil
	}
	if m.Kind == vsr.Reply && (m.Op == 0 || m.Commit < m.Op) {
		return nil
	}
	c.pending = false
	c.view = max(c.view, m.View)
	c.response = m
	return []vsr.Effect{{Kind: vsr.CancelEffect}}
}
