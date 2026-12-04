package raft

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAppendEntriesRejectsStaleTerm(t *testing.T) {
	n, _, _ := newTestNode(t, "a", []string{"b", "c"}, 5)
	reply, err := n.HandleAppendEntries(&AppendEntriesArgs{Term: 4, LeaderID: "b"})
	require.NoError(t, err)
	assert.False(t, reply.Success)
	assert.Equal(t, uint64(5), reply.Term)
	assert.Equal(t, "", n.Status().LeaderID, "stale leader must not be recognised")
}

func TestHeartbeatMakesCandidateRecogniseLeader(t *testing.T) {
	n, _, _ := newTestNode(t, "a", []string{"b", "c"}, 1)
	n.mu.Lock()
	n.startElectionLocked() // candidate in term 2
	require.Equal(t, Candidate, n.Status().Role)

	reply, err := n.HandleAppendEntries(&AppendEntriesArgs{Term: 2, LeaderID: "b"})
	require.NoError(t, err)
	assert.True(t, reply.Success)
	s := n.Status()
	assert.Equal(t, Follower, s.Role)
	assert.Equal(t, "b", s.LeaderID)
	assert.Equal(t, uint64(2), s.Term)
}

func TestAppendEntriesMissingPrevEntry(t *testing.T) {
	n, _, _ := newTestNode(t, "a", []string{"b", "c"}, 1, 1, 1)
	reply, err := n.HandleAppendEntries(&AppendEntriesArgs{Term: 1, LeaderID: "b", PrevLogIndex: 5, PrevLogTerm: 1})
	require.NoError(t, err)
	assert.False(t, reply.Success)
	assert.Equal(t, uint64(3), reply.ConflictIndex)
	assert.Equal(t, uint64(0), reply.ConflictTerm)
}

func TestAppendEntriesConflictTermHint(t *testing.T) {
	// follower log terms: 1 1 2 2 2
	n, _, _ := newTestNode(t, "a", []string{"b", "c"}, 3, 1, 1, 2, 2, 2)
	reply, err := n.HandleAppendEntries(&AppendEntriesArgs{Term: 3, LeaderID: "b", PrevLogIndex: 5, PrevLogTerm: 3})
	require.NoError(t, err)
	assert.False(t, reply.Success)
	assert.Equal(t, uint64(2), reply.ConflictTerm)
	assert.Equal(t, uint64(3), reply.ConflictIndex, "first index of the conflicting term")
}

func TestAppendEntriesTruncatesConflictingSuffix(t *testing.T) {
	// follower has uncommitted entries 3,4 from term 2; leader of term 3 has
	// a different entry at index 3.
	n, st, _ := newTestNode(t, "a", []string{"b", "c"}, 2, 1, 1, 2, 2)
	reply, err := n.HandleAppendEntries(&AppendEntriesArgs{
		Term: 3, LeaderID: "b", PrevLogIndex: 2, PrevLogTerm: 1,
		Entries: []LogEntry{{Index: 3, Term: 3, Type: EntryCommand, Command: []byte(`"new"`)}},
	})
	require.NoError(t, err)
	require.True(t, reply.Success)
	assert.Equal(t, []uint64{1, 1, 3}, termsOf(n.LogEntries(1)))

	stored, _ := st.LoadLog()
	assert.Equal(t, []uint64{1, 1, 3}, termsOf(stored), "truncation must be persisted")
}

func TestStaleShorterAppendDoesNotTruncate(t *testing.T) {
	n, _, _ := newTestNode(t, "a", []string{"b", "c"}, 1)
	e := func(i uint64) LogEntry { return LogEntry{Index: i, Term: 1, Type: EntryCommand, Command: []byte(`1`)} }
	_, err := n.HandleAppendEntries(&AppendEntriesArgs{Term: 1, LeaderID: "b", Entries: []LogEntry{e(1), e(2), e(3)}})
	require.NoError(t, err)
	// A delayed, older AppendEntries carrying only entry 1 arrives late.
	reply, err := n.HandleAppendEntries(&AppendEntriesArgs{Term: 1, LeaderID: "b", Entries: []LogEntry{e(1)}})
	require.NoError(t, err)
	assert.True(t, reply.Success)
	assert.Len(t, n.LogEntries(1), 3, "matching prefix must not truncate later entries")
}

func TestFollowerCommitLimitedToLastNewEntry(t *testing.T) {
	// The follower holds stale entries 2,3 (term 1). The leader only proves
	// a match up to index 1, so commitIndex must not exceed 1 even though
	// leaderCommit is 3.
	n, _, fsm := newTestNode(t, "a", []string{"b", "c"}, 1, 1, 1, 1)
	reply, err := n.HandleAppendEntries(&AppendEntriesArgs{Term: 2, LeaderID: "b", PrevLogIndex: 1, PrevLogTerm: 1, LeaderCommit: 3})
	require.NoError(t, err)
	require.True(t, reply.Success)
	assert.Equal(t, uint64(1), n.Status().CommitIndex)
	assert.Empty(t, fsm.applied, "applier not started; nothing applied yet")
}

// makeLeader puts an unstarted node into leader state for term without
// running an election (no no-op entry is appended).
func makeLeader(n *Node, term uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.currentTerm = term
	n.role = Leader
	n.leaderID = n.id
	n.nextIndex, n.matchIndex = map[string]uint64{}, map[string]uint64{}
	n.lastAck, n.ackedSeq = map[string]time.Time{}, map[string]uint64{}
	for _, p := range n.peers {
		n.nextIndex[p] = n.lastIndexLocked() + 1
	}
}

// TestCurrentTermCommitRestriction reproduces Figure 8 of the Raft paper: a
// leader must not commit an entry from a previous term just because it is
// stored on a majority; it commits only once an entry from its own term is.
func TestCurrentTermCommitRestriction(t *testing.T) {
	n, _, _ := newTestNode(t, "s1", []string{"s2", "s3"}, 4, 1, 2) // index 2 written in term 2
	makeLeader(n, 4)

	n.mu.Lock()
	n.matchIndex["s2"] = 2 // index 2 now on a majority (s1, s2)
	n.advanceCommitLocked()
	n.mu.Unlock()
	assert.Equal(t, uint64(0), n.Status().CommitIndex, "must not commit a previous-term entry by counting replicas")

	n.mu.Lock()
	n.log = append(n.log, LogEntry{Index: 3, Term: 4, Type: EntryCommand})
	n.matchIndex["s2"] = 3
	n.advanceCommitLocked()
	n.mu.Unlock()
	assert.Equal(t, uint64(3), n.Status().CommitIndex, "current-term entry commits, and with it all earlier entries")
}

func TestMajorityRequiredToCommit(t *testing.T) {
	n, _, _ := newTestNode(t, "s1", []string{"s2", "s3", "s4", "s5"}, 2, 2, 2)
	makeLeader(n, 2)
	n.mu.Lock()
	n.matchIndex["s2"] = 2 // 2 of 5: not a majority
	n.advanceCommitLocked()
	assert.Equal(t, uint64(0), n.commitIndex)
	n.matchIndex["s3"] = 1 // 3 of 5 have index 1
	n.advanceCommitLocked()
	assert.Equal(t, uint64(1), n.commitIndex)
	n.matchIndex["s4"] = 2 // 3 of 5 have index 2
	n.advanceCommitLocked()
	assert.Equal(t, uint64(2), n.commitIndex)
	n.mu.Unlock()
}

func TestLeaderBacktracksUsingConflictHint(t *testing.T) {
	// leader log terms: 1 1 1 4 4 5 5 6 6 6
	n, _, _ := newTestNode(t, "s1", []string{"s2", "s3"}, 6, 1, 1, 1, 4, 4, 5, 5, 6, 6, 6)
	makeLeader(n, 6)

	args, seq, ok := n.buildAppendEntries("s2")
	require.True(t, ok)
	assert.Equal(t, uint64(10), args.PrevLogIndex)

	// Follower has 1 1 1 4 4 4 4: conflict at 10 is "missing", index 8.
	more := n.handleAppendEntriesReply("s2", args, seq, &AppendEntriesReply{Term: 6, ConflictIndex: 8})
	assert.True(t, more)
	assert.Equal(t, uint64(8), n.Status().Progress[0].NextIndex)

	// Next attempt prev=7 (term 5) conflicts with the follower's term 4,
	// which the leader has up to index 5 -> resume at 6.
	args, seq, _ = n.buildAppendEntries("s2")
	assert.Equal(t, uint64(7), args.PrevLogIndex)
	more = n.handleAppendEntriesReply("s2", args, seq, &AppendEntriesReply{Term: 6, ConflictTerm: 4, ConflictIndex: 4})
	assert.True(t, more)
	assert.Equal(t, uint64(6), n.Status().Progress[0].NextIndex)

	// A successful reply sets matchIndex and nextIndex.
	args, seq, _ = n.buildAppendEntries("s2")
	assert.Equal(t, uint64(5), args.PrevLogIndex)
	assert.Len(t, args.Entries, 5)
	more = n.handleAppendEntriesReply("s2", args, seq, &AppendEntriesReply{Term: 6, Success: true})
	assert.False(t, more)
	p := n.Status().Progress[0]
	assert.Equal(t, uint64(10), p.MatchIndex)
	assert.Equal(t, uint64(11), p.NextIndex)
	assert.Equal(t, uint64(10), n.Status().CommitIndex, "s1+s2 majority on a term-6 entry")
}

func TestLeaderStepsDownOnHigherTermReply(t *testing.T) {
	n, _, _ := newTestNode(t, "s1", []string{"s2", "s3"}, 2, 1)
	makeLeader(n, 2)
	args, seq, _ := n.buildAppendEntries("s2")
	more := n.handleAppendEntriesReply("s2", args, seq, &AppendEntriesReply{Term: 9})
	assert.False(t, more)
	s := n.Status()
	assert.Equal(t, Follower, s.Role)
	assert.Equal(t, uint64(9), s.Term)
}
