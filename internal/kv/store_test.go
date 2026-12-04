package kv

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"raftkv/internal/raft"
	"raftkv/internal/storage"
)

func cmd(t *testing.T, idx uint64, op, key, value string) raft.LogEntry {
	t.Helper()
	b, err := Command{Op: op, Key: key, Value: value}.Encode()
	require.NoError(t, err)
	return raft.LogEntry{Index: idx, Term: 1, Type: raft.EntryCommand, Command: b}
}

func openStore(t *testing.T, dir string) (*Store, *storage.Bolt) {
	t.Helper()
	db, err := storage.Open(dir)
	require.NoError(t, err)
	s, err := Open(db)
	require.NoError(t, err)
	return s, db
}

func TestApplyInOrderWithResults(t *testing.T) {
	s, db := openStore(t, t.TempDir())
	defer db.Close()

	res, err := s.Apply([]raft.LogEntry{
		{Index: 1, Term: 1, Type: raft.EntryNoop},
		cmd(t, 2, OpPut, "name", "divya"),
		cmd(t, 3, OpDelete, "name", ""),
		cmd(t, 4, OpDelete, "name", ""),
		cmd(t, 5, OpPut, "city", "chennai"),
	})
	require.NoError(t, err)
	require.Len(t, res, 5)
	assert.Equal(t, PutResult{}, res[1].Value)
	assert.Equal(t, DeleteResult{Existed: true}, res[2].Value, "delete sees the put earlier in the same batch")
	assert.Equal(t, DeleteResult{Existed: false}, res[3].Value)

	_, ok := s.Get("name")
	assert.False(t, ok)
	v, ok := s.Get("city")
	assert.True(t, ok)
	assert.Equal(t, "chennai", v)
	assert.Equal(t, uint64(5), s.LastApplied())
}

func TestApplyRejectsGapsAndReplays(t *testing.T) {
	s, db := openStore(t, t.TempDir())
	defer db.Close()
	_, err := s.Apply([]raft.LogEntry{cmd(t, 2, OpPut, "a", "1")})
	assert.Error(t, err, "index 1 was skipped")

	_, err = s.Apply([]raft.LogEntry{cmd(t, 1, OpPut, "a", "1")})
	require.NoError(t, err)
	_, err = s.Apply([]raft.LogEntry{cmd(t, 1, OpPut, "a", "2")})
	assert.Error(t, err, "re-applying index 1 must be refused")
	v, _ := s.Get("a")
	assert.Equal(t, "1", v)
}

func TestInvalidCommandIsDeterministicNotFatal(t *testing.T) {
	s, db := openStore(t, t.TempDir())
	defer db.Close()
	res, err := s.Apply([]raft.LogEntry{
		{Index: 1, Term: 1, Type: raft.EntryCommand, Command: []byte(`{"op":"explode","key":"k"}`)},
		{Index: 2, Term: 1, Type: raft.EntryCommand, Command: []byte(`not json`)},
	})
	require.NoError(t, err)
	assert.ErrorIs(t, res[0].Err, ErrInvalidCommand)
	assert.ErrorIs(t, res[1].Err, ErrInvalidCommand)
	assert.Equal(t, uint64(2), s.LastApplied())
}

func TestStateSurvivesReopen(t *testing.T) {
	dir := t.TempDir()
	s, db := openStore(t, dir)
	_, err := s.Apply([]raft.LogEntry{cmd(t, 1, OpPut, "a", "1"), cmd(t, 2, OpPut, "b", "2"), cmd(t, 3, OpDelete, "a", "")})
	require.NoError(t, err)
	require.NoError(t, db.Close())

	s, db = openStore(t, dir)
	defer db.Close()
	assert.Equal(t, uint64(3), s.LastApplied())
	assert.Equal(t, 1, s.Len())
	v, _ := s.Get("b")
	assert.Equal(t, "2", v)
}

func TestPersistFailureLeavesMemoryUntouched(t *testing.T) {
	s, db := openStore(t, t.TempDir())
	require.NoError(t, db.Close())
	_, err := s.Apply([]raft.LogEntry{cmd(t, 1, OpPut, "a", "1")})
	require.Error(t, err)
	_, ok := s.Get("a")
	assert.False(t, ok)
	assert.Equal(t, uint64(0), s.LastApplied())
}
