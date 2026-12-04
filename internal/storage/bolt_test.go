package storage

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"raftkv/internal/raft"
)

func entry(i, term uint64) raft.LogEntry {
	return raft.LogEntry{Index: i, Term: term, Type: raft.EntryCommand, Command: []byte(`{"op":"put"}`)}
}

func TestHardStateRoundTripAcrossReopen(t *testing.T) {
	dir := t.TempDir()
	b, err := Open(dir)
	require.NoError(t, err)
	hs, err := b.LoadHardState()
	require.NoError(t, err)
	assert.Equal(t, raft.HardState{}, hs, "fresh store starts at term 0 with no vote")

	require.NoError(t, b.SaveHardState(raft.HardState{CurrentTerm: 7, VotedFor: "node2"}))
	require.NoError(t, b.Close())

	b, err = Open(dir)
	require.NoError(t, err)
	defer b.Close()
	hs, err = b.LoadHardState()
	require.NoError(t, err)
	assert.Equal(t, raft.HardState{CurrentTerm: 7, VotedFor: "node2"}, hs)
}

func TestLogAppendTruncateAndReload(t *testing.T) {
	dir := t.TempDir()
	b, err := Open(dir)
	require.NoError(t, err)

	require.NoError(t, b.TruncateAndAppend(0, []raft.LogEntry{entry(1, 1), entry(2, 1), entry(3, 2), entry(4, 2)}))
	// Replace the conflicting suffix starting at 3 with a single term-3 entry.
	require.NoError(t, b.TruncateAndAppend(3, []raft.LogEntry{entry(3, 3)}))
	require.NoError(t, b.Close())

	b, err = Open(dir)
	require.NoError(t, err)
	defer b.Close()
	log, err := b.LoadLog()
	require.NoError(t, err)
	require.Len(t, log, 3)
	for i, wantTerm := range []uint64{1, 1, 3} {
		assert.Equal(t, uint64(i+1), log[i].Index)
		assert.Equal(t, wantTerm, log[i].Term)
	}
	assert.JSONEq(t, `{"op":"put"}`, string(log[2].Command))
}

func TestLogOrderingBeyondTenEntries(t *testing.T) {
	// Keys are big-endian so index 10 sorts after index 9.
	b, err := Open(t.TempDir())
	require.NoError(t, err)
	defer b.Close()
	var entries []raft.LogEntry
	for i := uint64(1); i <= 300; i++ {
		entries = append(entries, entry(i, 1))
	}
	require.NoError(t, b.TruncateAndAppend(0, entries))
	log, err := b.LoadLog()
	require.NoError(t, err)
	require.Len(t, log, 300)
	for i, e := range log {
		require.Equal(t, uint64(i+1), e.Index)
	}
}

func TestApplyKVPersistsDataWithLastApplied(t *testing.T) {
	dir := t.TempDir()
	b, err := Open(dir)
	require.NoError(t, err)
	require.NoError(t, b.ApplyKV([]KVOp{{Key: "a", Value: "1"}, {Key: "b", Value: "2"}}, 5))
	require.NoError(t, b.ApplyKV([]KVOp{{Key: "a", Delete: true}, {Key: "b", Value: "3"}}, 6))
	require.NoError(t, b.Close())

	b, err = Open(dir)
	require.NoError(t, err)
	defer b.Close()
	data, applied, err := b.LoadKV()
	require.NoError(t, err)
	assert.Equal(t, uint64(6), applied)
	assert.Equal(t, map[string]string{"b": "3"}, data)
}

func TestClosedStoreReturnsErrors(t *testing.T) {
	b, err := Open(t.TempDir())
	require.NoError(t, err)
	require.NoError(t, b.Close())
	assert.Error(t, b.SaveHardState(raft.HardState{CurrentTerm: 1}), "writes after close must fail, not silently succeed")
	assert.Error(t, b.TruncateAndAppend(0, []raft.LogEntry{entry(1, 1)}))
	assert.Error(t, b.ApplyKV([]KVOp{{Key: "k", Value: "v"}}, 1))
}
