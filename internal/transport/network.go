package transport

import (
	"context"
	"errors"
	"math/rand"
	"sync"
	"time"

	"raftkv/internal/raft"
)

// Handler is the receiving side of Raft RPCs (implemented by *raft.Node).
type Handler interface {
	HandleRequestVote(*raft.RequestVoteArgs) (*raft.RequestVoteReply, error)
	HandleAppendEntries(*raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error)
}

// ErrUnreachable is returned when the simulated network drops a message,
// the link is blocked or the destination is down.
var ErrUnreachable = errors.New("transport: peer unreachable")

type link struct{ from, to string }

// Network is an in-memory network for fault-injection tests. Messages can be
// dropped at random, delayed (which also reorders them), and links can be
// blocked one-way or both ways to build arbitrary partitions. Both the
// request and the reply must cross the network, so a reply can be lost
// after the receiver already processed the request — just like real TCP
// connections that break mid-call.
type Network struct {
	mu       sync.Mutex
	handlers map[string]Handler
	blocked  map[link]bool
	dropRate float64
	minDelay time.Duration
	maxDelay time.Duration
	rng      *rand.Rand
	sent     uint64
	dropped  uint64
}

// NewNetwork creates a network; seed makes random drops/delays repeatable.
func NewNetwork(seed int64) *Network {
	return &Network{
		handlers: make(map[string]Handler),
		blocked:  make(map[link]bool),
		rng:      rand.New(rand.NewSource(seed)),
	}
}

// Register attaches a node; it becomes reachable.
func (n *Network) Register(id string, h Handler) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.handlers[id] = h
}

// Unregister detaches a node, as if its process crashed.
func (n *Network) Unregister(id string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.handlers, id)
}

// Block drops every message from -> to (one direction).
func (n *Network) Block(from, to string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.blocked[link{from, to}] = true
}

// Unblock restores from -> to.
func (n *Network) Unblock(from, to string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.blocked, link{from, to})
}

// Isolate cuts id off from every other node in both directions.
func (n *Network) Isolate(id string, all []string) {
	for _, o := range all {
		if o != id {
			n.Block(id, o)
			n.Block(o, id)
		}
	}
}

// Partition splits nodes into groups that can only talk within themselves.
func (n *Network) Partition(groups ...[]string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.blocked = make(map[link]bool)
	group := make(map[string]int)
	for gi, g := range groups {
		for _, id := range g {
			group[id] = gi
		}
	}
	for a, ga := range group {
		for b, gb := range group {
			if ga != gb {
				n.blocked[link{a, b}] = true
			}
		}
	}
}

// Heal removes every blocked link and disables drops and delays.
func (n *Network) Heal() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.blocked = make(map[link]bool)
	n.dropRate = 0
	n.minDelay, n.maxDelay = 0, 0
}

// SetDropRate drops each message (request or reply) with probability p.
func (n *Network) SetDropRate(p float64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.dropRate = p
}

// SetDelay delays each message by a random duration in [min, max].
func (n *Network) SetDelay(min, max time.Duration) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.minDelay, n.maxDelay = min, max
}

// Stats returns how many messages were sent and dropped.
func (n *Network) Stats() (sent, dropped uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.sent, n.dropped
}

// pass decides whether one message from -> to gets through, and how long
// it is delayed.
func (n *Network) pass(from, to string) (bool, time.Duration) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.sent++
	if n.blocked[link{from, to}] || (n.dropRate > 0 && n.rng.Float64() < n.dropRate) {
		n.dropped++
		return false, 0
	}
	d := n.minDelay
	if n.maxDelay > n.minDelay {
		d += time.Duration(n.rng.Int63n(int64(n.maxDelay - n.minDelay)))
	}
	return true, d
}

func (n *Network) handler(id string) Handler {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.handlers[id]
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// deliver carries one request and its reply across the network.
func deliver[R any](ctx context.Context, n *Network, from, to string, call func(Handler) (R, error)) (R, error) {
	var zero R
	ok, d := n.pass(from, to)
	if err := sleepCtx(ctx, d); err != nil {
		return zero, err
	}
	if !ok {
		// A lost message looks like a timeout to the sender; fail fast
		// instead so tests are quicker, which is equivalent for Raft.
		return zero, ErrUnreachable
	}
	h := n.handler(to)
	if h == nil {
		return zero, ErrUnreachable
	}
	reply, err := call(h)
	if err != nil {
		return zero, err
	}
	ok, d = n.pass(to, from)
	if err := sleepCtx(ctx, d); err != nil {
		return zero, err
	}
	if !ok || n.handler(from) == nil {
		return zero, ErrUnreachable
	}
	return reply, nil
}

// Endpoint returns the raft.Transport used by node id.
func (n *Network) Endpoint(id string) raft.Transport { return &endpoint{net: n, id: id} }

type endpoint struct {
	net *Network
	id  string
}

func (e *endpoint) RequestVote(ctx context.Context, peer string, args *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	cp := *args
	return deliver(ctx, e.net, e.id, peer, func(h Handler) (*raft.RequestVoteReply, error) {
		return h.HandleRequestVote(&cp)
	})
}

func (e *endpoint) AppendEntries(ctx context.Context, peer string, args *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	cp := *args
	cp.Entries = append([]raft.LogEntry(nil), args.Entries...)
	return deliver(ctx, e.net, e.id, peer, func(h Handler) (*raft.AppendEntriesReply, error) {
		return h.HandleAppendEntries(&cp)
	})
}
