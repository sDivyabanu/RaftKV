package raft

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"
)

// memStorage is an in-memory Storage for unit tests.
type memStorage struct {
	mu   sync.Mutex
	hs   HardState
	log  []LogEntry
	fail bool
}

func (m *memStorage) LoadHardState() (HardState, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.hs, nil
}

func (m *memStorage) SaveHardState(hs HardState) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fail {
		return errors.New("disk failure")
	}
	m.hs = hs
	return nil
}

func (m *memStorage) LoadLog() ([]LogEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]LogEntry(nil), m.log...), nil
}

func (m *memStorage) TruncateAndAppend(from uint64, entries []LogEntry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fail {
		return errors.New("disk failure")
	}
	if from > 0 && int(from) <= len(m.log) {
		m.log = m.log[:from-1]
	}
	m.log = append(m.log, entries...)
	return nil
}

// memFSM records applied entries.
type memFSM struct {
	mu      sync.Mutex
	applied []LogEntry
}

func (f *memFSM) Apply(entries []LogEntry) ([]ApplyResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	res := make([]ApplyResult, len(entries))
	for i, e := range entries {
		f.applied = append(f.applied, e)
		res[i] = ApplyResult{Value: string(e.Command)}
	}
	return res, nil
}

func (f *memFSM) LastApplied() uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.applied) == 0 {
		return 0
	}
	return f.applied[len(f.applied)-1].Index
}

// nopTransport fails every RPC; handler-level tests drive nodes directly.
type nopTransport struct{}

func (nopTransport) RequestVote(context.Context, string, *RequestVoteArgs) (*RequestVoteReply, error) {
	return nil, errors.New("unreachable")
}
func (nopTransport) AppendEntries(context.Context, string, *AppendEntriesArgs) (*AppendEntriesReply, error) {
	return nil, errors.New("unreachable")
}

func quietLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// newTestNode builds an unstarted node whose log holds entries with the
// given terms (index i+1 has terms[i]).
func newTestNode(t *testing.T, id string, peers []string, term uint64, terms ...uint64) (*Node, *memStorage, *memFSM) {
	t.Helper()
	st := &memStorage{hs: HardState{CurrentTerm: term}}
	for i, tm := range terms {
		st.log = append(st.log, LogEntry{Index: uint64(i + 1), Term: tm, Type: EntryCommand, Command: []byte(`"x"`)})
	}
	fsm := &memFSM{}
	n, err := New(Config{
		ID: id, Peers: peers,
		ElectionTimeout:   time.Hour, // never fires in handler tests
		HeartbeatInterval: time.Minute,
		Logger:            quietLogger(),
	}, nopTransport{}, st, fsm)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(n.Stop)
	return n, st, fsm
}

func termsOf(entries []LogEntry) []uint64 {
	out := make([]uint64, len(entries))
	for i, e := range entries {
		out[i] = e.Term
	}
	return out
}
