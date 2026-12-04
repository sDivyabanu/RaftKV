package raft

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRequestVoteRejectsStaleTerm(t *testing.T) {
	n, _, _ := newTestNode(t, "a", []string{"b", "c"}, 5)
	reply, err := n.HandleRequestVote(&RequestVoteArgs{Term: 4, CandidateID: "b"})
	require.NoError(t, err)
	assert.False(t, reply.VoteGranted)
	assert.Equal(t, uint64(5), reply.Term)
}

func TestRequestVoteOneVotePerTerm(t *testing.T) {
	n, st, _ := newTestNode(t, "a", []string{"b", "c"}, 1)
	r1, err := n.HandleRequestVote(&RequestVoteArgs{Term: 2, CandidateID: "b"})
	require.NoError(t, err)
	assert.True(t, r1.VoteGranted)

	r2, err := n.HandleRequestVote(&RequestVoteArgs{Term: 2, CandidateID: "c"})
	require.NoError(t, err)
	assert.False(t, r2.VoteGranted, "second candidate in same term must be rejected")

	// Re-delivery of the same request is idempotent.
	r3, err := n.HandleRequestVote(&RequestVoteArgs{Term: 2, CandidateID: "b"})
	require.NoError(t, err)
	assert.True(t, r3.VoteGranted)

	// The vote is durable before the reply is sent.
	hs, _ := st.LoadHardState()
	assert.Equal(t, HardState{CurrentTerm: 2, VotedFor: "b"}, hs)
}

func TestRequestVoteUpToDateRestriction(t *testing.T) {
	cases := []struct {
		name              string
		lastIndex, lastTm uint64
		grant             bool
	}{
		{"lower last term", 10, 1, false},
		{"same term shorter log", 2, 2, false},
		{"same term same length", 3, 2, true},
		{"same term longer log", 9, 2, true},
		{"higher last term shorter log", 1, 3, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			n, _, _ := newTestNode(t, "a", []string{"b", "c"}, 2, 1, 2, 2) // last = (3, term 2)
			reply, err := n.HandleRequestVote(&RequestVoteArgs{
				Term: 3, CandidateID: "b", LastLogIndex: tc.lastIndex, LastLogTerm: tc.lastTm,
			})
			require.NoError(t, err)
			assert.Equal(t, tc.grant, reply.VoteGranted)
			// The higher term is adopted even when the vote is refused.
			assert.Equal(t, uint64(3), n.Status().Term)
		})
	}
}

func TestHigherTermMakesLeaderStepDown(t *testing.T) {
	n, st, _ := newTestNode(t, "a", []string{"b", "c"}, 3)
	n.mu.Lock()
	n.startElectionLocked() // term 4, candidate; unlocks
	n.mu.Lock()
	n.becomeLeaderLocked()
	n.mu.Unlock()
	require.Equal(t, Leader, n.Status().Role)

	reply, err := n.HandleAppendEntries(&AppendEntriesArgs{Term: 7, LeaderID: "b"})
	require.NoError(t, err)
	assert.True(t, reply.Success)
	s := n.Status()
	assert.Equal(t, Follower, s.Role)
	assert.Equal(t, uint64(7), s.Term)
	assert.Equal(t, "b", s.LeaderID)
	hs, _ := st.LoadHardState()
	assert.Equal(t, uint64(7), hs.CurrentTerm)
	assert.Equal(t, "", hs.VotedFor)
}

func TestVoteNotGrantedWhenStorageFails(t *testing.T) {
	n, st, _ := newTestNode(t, "a", []string{"b", "c"}, 1)
	st.mu.Lock()
	st.fail = true
	st.mu.Unlock()
	_, err := n.HandleRequestVote(&RequestVoteArgs{Term: 2, CandidateID: "b"})
	require.Error(t, err)
	assert.False(t, n.Status().Healthy, "node must halt after a storage failure")
}

func TestElectionTimeoutStartsElectionAndRetries(t *testing.T) {
	st := &memStorage{}
	n, err := New(Config{
		ID: "a", Peers: []string{"b", "c"},
		ElectionTimeout: 30 * time.Millisecond, HeartbeatInterval: 10 * time.Millisecond,
		Logger: quietLogger(),
	}, nopTransport{}, st, &memFSM{})
	require.NoError(t, err)
	n.Start()
	defer n.Stop()

	// With every peer unreachable no candidate can win; the node must keep
	// retrying with new terms rather than getting stuck.
	require.Eventually(t, func() bool { return n.Status().Term >= 3 }, 2*time.Second, 5*time.Millisecond)
	s := n.Status()
	assert.Equal(t, Candidate, s.Role)
	assert.Equal(t, "a", s.VotedFor)
	assert.GreaterOrEqual(t, n.Metrics.ElectionsStarted.Load(), uint64(3))
}

func TestSingleNodeClusterElectsItselfAndCommits(t *testing.T) {
	fsm := &memFSM{}
	n, err := New(Config{
		ID: "solo", ElectionTimeout: 30 * time.Millisecond, HeartbeatInterval: 10 * time.Millisecond,
		Logger: quietLogger(),
	}, nopTransport{}, &memStorage{}, fsm)
	require.NoError(t, err)
	n.Start()
	defer n.Stop()
	require.Eventually(t, func() bool { return n.Status().Role == Leader }, 2*time.Second, 5*time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	res, idx, err := n.Propose(ctx, []byte(`"hello"`))
	require.NoError(t, err)
	assert.Equal(t, uint64(2), idx) // index 1 is the leader's no-op
	assert.Equal(t, `"hello"`, res.Value)

	ri, err := n.ReadIndex(ctx)
	require.NoError(t, err)
	assert.GreaterOrEqual(t, ri, uint64(2))
}

func TestProposeOnFollowerReturnsNotLeader(t *testing.T) {
	n, _, _ := newTestNode(t, "a", []string{"b", "c"}, 1)
	_, err := n.HandleAppendEntries(&AppendEntriesArgs{Term: 1, LeaderID: "b"})
	require.NoError(t, err)
	_, _, err = n.Propose(context.Background(), []byte(`1`))
	var nl *NotLeaderError
	require.True(t, errors.As(err, &nl))
	assert.Equal(t, "b", nl.LeaderID)

	_, err = n.ReadIndex(context.Background())
	require.True(t, errors.As(err, &nl))
}
