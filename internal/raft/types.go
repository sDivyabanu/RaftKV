// Package raft is a from-scratch implementation of the Raft consensus
// algorithm (Ongaro & Ousterhout, "In Search of an Understandable Consensus
// Algorithm"). It provides leader election, log replication, persistence of
// the term/vote/log, a commit rule restricted to current-term entries,
// ReadIndex-based linearizable reads and CheckQuorum leader step-down.
//
// The package is transport- and storage-agnostic: callers provide a
// Transport (HTTP in production, an in-memory fault-injecting network in
// tests), a Storage (bbolt) and a StateMachine (the key-value store).
package raft

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
)

// Role is the role a node currently plays in the cluster.
type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	default:
		return fmt.Sprintf("role(%d)", int(r))
	}
}

// MarshalJSON renders the role as its name.
func (r Role) MarshalJSON() ([]byte, error) { return json.Marshal(r.String()) }

// UnmarshalJSON parses a role name.
func (r *Role) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	switch s {
	case "follower":
		*r = Follower
	case "candidate":
		*r = Candidate
	case "leader":
		*r = Leader
	default:
		return fmt.Errorf("unknown role %q", s)
	}
	return nil
}

// EntryType distinguishes client commands from internal no-op entries.
type EntryType uint8

const (
	// EntryNoop is appended by every new leader at the start of its term so
	// that it can commit entries from previous terms and serve ReadIndex reads.
	EntryNoop EntryType = 1
	// EntryCommand carries an opaque command for the state machine.
	EntryCommand EntryType = 2
)

// LogEntry is a single entry of the replicated log. Index 0 is a sentinel
// that is never stored; real entries start at index 1.
type LogEntry struct {
	Index   uint64          `json:"index"`
	Term    uint64          `json:"term"`
	Type    EntryType       `json:"type"`
	Command json.RawMessage `json:"command,omitempty"`
}

// HardState is the state Raft must persist before answering any RPC.
type HardState struct {
	CurrentTerm uint64 `json:"current_term"`
	VotedFor    string `json:"voted_for"`
}

// RequestVoteArgs is the RequestVote RPC request (Raft §5.2, §5.4).
type RequestVoteArgs struct {
	Term         uint64 `json:"term"`
	CandidateID  string `json:"candidate_id"`
	LastLogIndex uint64 `json:"last_log_index"`
	LastLogTerm  uint64 `json:"last_log_term"`
}

// RequestVoteReply is the RequestVote RPC response.
type RequestVoteReply struct {
	Term        uint64 `json:"term"`
	VoteGranted bool   `json:"vote_granted"`
}

// AppendEntriesArgs is the AppendEntries RPC request (Raft §5.3). An empty
// Entries slice is a heartbeat.
type AppendEntriesArgs struct {
	Term         uint64     `json:"term"`
	LeaderID     string     `json:"leader_id"`
	PrevLogIndex uint64     `json:"prev_log_index"`
	PrevLogTerm  uint64     `json:"prev_log_term"`
	Entries      []LogEntry `json:"entries,omitempty"`
	LeaderCommit uint64     `json:"leader_commit"`
}

// AppendEntriesReply is the AppendEntries RPC response. On a log mismatch
// the follower returns ConflictTerm/ConflictIndex so the leader can skip a
// whole conflicting term at once instead of decrementing nextIndex by one.
type AppendEntriesReply struct {
	Term          uint64 `json:"term"`
	Success       bool   `json:"success"`
	ConflictIndex uint64 `json:"conflict_index,omitempty"`
	ConflictTerm  uint64 `json:"conflict_term,omitempty"`
}

// Transport sends RPCs to peers. Implementations must honour ctx
// cancellation and must return an error (never a zero reply) when the peer
// could not be reached.
type Transport interface {
	RequestVote(ctx context.Context, peer string, args *RequestVoteArgs) (*RequestVoteReply, error)
	AppendEntries(ctx context.Context, peer string, args *AppendEntriesArgs) (*AppendEntriesReply, error)
}

// Storage persists Raft's hard state and log. Every method must be durable
// when it returns nil.
type Storage interface {
	LoadHardState() (HardState, error)
	SaveHardState(HardState) error
	// LoadLog returns all stored entries in index order, starting at 1.
	LoadLog() ([]LogEntry, error)
	// TruncateAndAppend atomically deletes every entry with index >= from
	// (when from > 0) and then stores entries.
	TruncateAndAppend(from uint64, entries []LogEntry) error
}

// ApplyResult is the outcome of applying one entry to the state machine.
type ApplyResult struct {
	Value any
	Err   error
}

// StateMachine is the replicated application. Apply is called with
// committed entries in strictly increasing, gap-free index order (no-op
// entries included). It must durably record the last applied index together
// with the effects of the entries, and return one result per entry. A
// non-nil error means the state machine can no longer make progress.
type StateMachine interface {
	Apply(entries []LogEntry) ([]ApplyResult, error)
	LastApplied() uint64
}

var (
	// ErrStopped is returned after Stop or after a fatal storage error.
	ErrStopped = errors.New("raft: node stopped")
	// ErrLeadershipLost means the proposed entry was overwritten by another
	// leader and was definitely not committed.
	ErrLeadershipLost = errors.New("raft: leadership lost, entry discarded")
	// ErrTimeout means the operation did not finish before its deadline.
	// For proposals the outcome is unknown: the entry may still commit.
	ErrTimeout = errors.New("raft: operation timed out")
)

// NotLeaderError is returned when an operation requires the leader.
type NotLeaderError struct {
	LeaderID string // empty when no leader is currently known
}

func (e *NotLeaderError) Error() string {
	if e.LeaderID == "" {
		return "raft: not leader, no leader known"
	}
	return "raft: not leader, leader is " + e.LeaderID
}
