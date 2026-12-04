// Package transport carries Raft RPCs between nodes. HTTP is the production
// transport; Network is an in-memory, fault-injecting transport for tests.
package transport

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"raftkv/internal/raft"
)

// Internal RPC paths, served by the api package.
const (
	PathRequestVote   = "/internal/raft/request-vote"
	PathAppendEntries = "/internal/raft/append-entries"
)

// HTTP sends Raft RPCs as JSON over HTTP POST.
type HTTP struct {
	peers  map[string]string // peer ID -> base URL, e.g. http://node2:8080
	client *http.Client
}

// NewHTTP builds a transport for the given peers. Per-call deadlines come
// from the context; the client timeout is only a safety net.
func NewHTTP(peers map[string]string) *HTTP {
	cp := make(map[string]string, len(peers))
	for id, u := range peers {
		cp[id] = strings.TrimRight(u, "/")
	}
	return &HTTP{
		peers: cp,
		client: &http.Client{
			Timeout: 10 * time.Second,
			Transport: &http.Transport{
				MaxIdleConnsPerHost: 8,
				IdleConnTimeout:     60 * time.Second,
			},
		},
	}
}

// RequestVote implements raft.Transport.
func (h *HTTP) RequestVote(ctx context.Context, peer string, args *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	var reply raft.RequestVoteReply
	if err := h.call(ctx, peer, PathRequestVote, args, &reply); err != nil {
		return nil, err
	}
	return &reply, nil
}

// AppendEntries implements raft.Transport.
func (h *HTTP) AppendEntries(ctx context.Context, peer string, args *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	var reply raft.AppendEntriesReply
	if err := h.call(ctx, peer, PathAppendEntries, args, &reply); err != nil {
		return nil, err
	}
	return &reply, nil
}

func (h *HTTP) call(ctx context.Context, peer, path string, in, out any) error {
	base, ok := h.peers[peer]
	if !ok {
		return fmt.Errorf("transport: unknown peer %q", peer)
	}
	body, err := json.Marshal(in)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := h.client.Do(req)
	if err != nil {
		return fmt.Errorf("transport: %s %s: %w", peer, path, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("transport: %s %s: status %d", peer, path, resp.StatusCode)
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return fmt.Errorf("transport: decode reply from %s: %w", peer, err)
	}
	return nil
}
