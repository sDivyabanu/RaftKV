// Package kv is the replicated key-value state machine. Committed Raft
// entries are applied here: first durably to bbolt, then to an in-memory
// map that serves reads.
package kv

import (
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	"raftkv/internal/raft"
	"raftkv/internal/storage"
)

// Operation names used in commands.
const (
	OpPut    = "put"
	OpDelete = "delete"
)

// Command is the payload of an EntryCommand log entry.
type Command struct {
	Op    string `json:"op"`
	Key   string `json:"key"`
	Value string `json:"value,omitempty"`
}

// Encode serialises the command for Propose.
func (c Command) Encode() ([]byte, error) { return json.Marshal(c) }

// PutResult is returned for an applied put.
type PutResult struct{}

// DeleteResult is returned for an applied delete.
type DeleteResult struct {
	Existed bool
}

// ErrInvalidCommand is returned (as an ApplyResult error, not a fatal error)
// for a committed entry that cannot be decoded. Every replica rejects it the
// same way, so the state machines stay identical.
var ErrInvalidCommand = errors.New("kv: invalid command")

// Persister is the durable backing store (implemented by storage.Bolt).
type Persister interface {
	ApplyKV(ops []storage.KVOp, lastApplied uint64) error
	LoadKV() (map[string]string, uint64, error)
}

// Store implements raft.StateMachine.
type Store struct {
	db Persister

	mu          sync.RWMutex
	data        map[string]string
	lastApplied uint64

	// OnApply, when set, observes every applied entry (used by tests to
	// check State Machine Safety). Called with the store's lock held.
	OnApply func(raft.LogEntry)
}

// Open loads the persisted state.
func Open(db Persister) (*Store, error) {
	data, applied, err := db.LoadKV()
	if err != nil {
		return nil, fmt.Errorf("kv: load state: %w", err)
	}
	return &Store{db: db, data: data, lastApplied: applied}, nil
}

// LastApplied implements raft.StateMachine.
func (s *Store) LastApplied() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.lastApplied
}

// Apply implements raft.StateMachine. The whole batch is persisted in one
// transaction before the in-memory map changes, so a crash can never leave
// the map ahead of disk.
func (s *Store) Apply(entries []raft.LogEntry) ([]raft.ApplyResult, error) {
	if len(entries) == 0 {
		return nil, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if entries[0].Index != s.lastApplied+1 {
		return nil, fmt.Errorf("kv: apply out of order: got %d, expected %d", entries[0].Index, s.lastApplied+1)
	}

	// Compute results against a view that includes earlier ops in the batch.
	results := make([]raft.ApplyResult, len(entries))
	ops := make([]storage.KVOp, 0, len(entries))
	overlay := make(map[string]*string)
	lookup := func(k string) bool {
		if v, ok := overlay[k]; ok {
			return v != nil
		}
		_, ok := s.data[k]
		return ok
	}
	for i, e := range entries {
		if e.Type != raft.EntryCommand {
			continue // no-op entries only advance lastApplied
		}
		var c Command
		if err := json.Unmarshal(e.Command, &c); err != nil || c.Key == "" {
			results[i] = raft.ApplyResult{Err: ErrInvalidCommand}
			continue
		}
		switch c.Op {
		case OpPut:
			v := c.Value
			overlay[c.Key] = &v
			ops = append(ops, storage.KVOp{Key: c.Key, Value: c.Value})
			results[i] = raft.ApplyResult{Value: PutResult{}}
		case OpDelete:
			existed := lookup(c.Key)
			overlay[c.Key] = nil
			ops = append(ops, storage.KVOp{Key: c.Key, Delete: true})
			results[i] = raft.ApplyResult{Value: DeleteResult{Existed: existed}}
		default:
			results[i] = raft.ApplyResult{Err: ErrInvalidCommand}
		}
	}

	last := entries[len(entries)-1].Index
	if err := s.db.ApplyKV(ops, last); err != nil {
		return nil, fmt.Errorf("kv: persist: %w", err)
	}
	for k, v := range overlay {
		if v == nil {
			delete(s.data, k)
		} else {
			s.data[k] = *v
		}
	}
	s.lastApplied = last
	if s.OnApply != nil {
		for _, e := range entries {
			s.OnApply(e)
		}
	}
	return results, nil
}

// Get returns the locally applied value for key. Callers needing
// linearizable reads must call raft.Node.ReadIndex first.
func (s *Store) Get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.data[key]
	return v, ok
}

// Len returns the number of keys.
func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.data)
}
