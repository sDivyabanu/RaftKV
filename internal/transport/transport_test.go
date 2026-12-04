package transport

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"raftkv/internal/raft"
)

type countingHandler struct{ votes, appends atomic.Int64 }

func (h *countingHandler) HandleRequestVote(a *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	h.votes.Add(1)
	return &raft.RequestVoteReply{Term: a.Term, VoteGranted: true}, nil
}

func (h *countingHandler) HandleAppendEntries(a *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	h.appends.Add(1)
	return &raft.AppendEntriesReply{Term: a.Term, Success: true}, nil
}

func TestNetworkDeliversAndBlocks(t *testing.T) {
	net := NewNetwork(1)
	a, b := &countingHandler{}, &countingHandler{}
	net.Register("a", a)
	net.Register("b", b)
	ctx := context.Background()

	r, err := net.Endpoint("a").RequestVote(ctx, "b", &raft.RequestVoteArgs{Term: 3})
	require.NoError(t, err)
	assert.True(t, r.VoteGranted)

	// One-way block of the reply path: b processes the request, a never
	// sees the answer.
	net.Block("b", "a")
	_, err = net.Endpoint("a").AppendEntries(ctx, "b", &raft.AppendEntriesArgs{Term: 3})
	assert.ErrorIs(t, err, ErrUnreachable)
	assert.Equal(t, int64(1), b.appends.Load(), "request was delivered, reply was lost")

	net.Heal()
	_, err = net.Endpoint("a").AppendEntries(ctx, "b", &raft.AppendEntriesArgs{Term: 3})
	assert.NoError(t, err)
}

func TestNetworkPartitionAndCrash(t *testing.T) {
	net := NewNetwork(1)
	for _, id := range []string{"a", "b", "c"} {
		net.Register(id, &countingHandler{})
	}
	net.Partition([]string{"a", "b"}, []string{"c"})
	ctx := context.Background()
	_, err := net.Endpoint("a").RequestVote(ctx, "b", &raft.RequestVoteArgs{})
	assert.NoError(t, err)
	_, err = net.Endpoint("a").RequestVote(ctx, "c", &raft.RequestVoteArgs{})
	assert.ErrorIs(t, err, ErrUnreachable)
	_, err = net.Endpoint("c").RequestVote(ctx, "b", &raft.RequestVoteArgs{})
	assert.ErrorIs(t, err, ErrUnreachable)

	net.Heal()
	net.Unregister("c") // crashed
	_, err = net.Endpoint("a").RequestVote(ctx, "c", &raft.RequestVoteArgs{})
	assert.ErrorIs(t, err, ErrUnreachable)
}

func TestNetworkDropRateAndDelay(t *testing.T) {
	net := NewNetwork(42)
	net.Register("a", &countingHandler{})
	net.Register("b", &countingHandler{})
	net.SetDropRate(0.5)
	ok := 0
	for i := 0; i < 200; i++ {
		if _, err := net.Endpoint("a").RequestVote(context.Background(), "b", &raft.RequestVoteArgs{}); err == nil {
			ok++
		}
	}
	// Request and reply each survive with p=0.5, so about 25% succeed.
	assert.Greater(t, ok, 20)
	assert.Less(t, ok, 90)
	sent, dropped := net.Stats()
	assert.Positive(t, dropped)
	assert.Greater(t, sent, dropped)

	net.Heal()
	net.SetDelay(30*time.Millisecond, 31*time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	_, err := net.Endpoint("a").RequestVote(ctx, "b", &raft.RequestVoteArgs{})
	assert.ErrorIs(t, err, context.DeadlineExceeded, "delays must respect the caller's deadline")
}

func TestHTTPTransportRoundTrip(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case PathAppendEntries:
			var a raft.AppendEntriesArgs
			require.NoError(t, json.NewDecoder(r.Body).Decode(&a))
			_ = json.NewEncoder(w).Encode(raft.AppendEntriesReply{Term: a.Term, Success: len(a.Entries) == 2})
		case PathRequestVote:
			http.Error(w, "boom", http.StatusInternalServerError)
		}
	}))
	defer srv.Close()

	tr := NewHTTP(map[string]string{"b": srv.URL + "/"})
	reply, err := tr.AppendEntries(context.Background(), "b", &raft.AppendEntriesArgs{
		Term: 4, Entries: []raft.LogEntry{{Index: 1, Term: 4}, {Index: 2, Term: 4, Command: json.RawMessage(`{"op":"put"}`)}},
	})
	require.NoError(t, err)
	assert.Equal(t, uint64(4), reply.Term)
	assert.True(t, reply.Success)

	_, err = tr.RequestVote(context.Background(), "b", &raft.RequestVoteArgs{Term: 1})
	assert.Error(t, err, "non-200 must be an error, never a zero-value reply")
	_, err = tr.RequestVote(context.Background(), "zzz", &raft.RequestVoteArgs{})
	assert.Error(t, err)
}
