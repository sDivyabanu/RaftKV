package raft

import (
	"context"
	"time"
)

// startElectionLocked turns the node into a candidate for a new term and
// asks every peer for its vote. It is called with n.mu held and releases it.
func (n *Node) startElectionLocked() {
	n.currentTerm++
	n.role = Candidate
	n.votedFor = n.id
	n.leaderID = ""
	if err := n.persistHardStateLocked(); err != nil {
		n.mu.Unlock()
		return
	}
	n.Metrics.ElectionsStarted.Add(1)
	n.resetElectionDeadlineLocked()
	n.votesGranted = map[string]bool{n.id: true}
	n.notifyLocked()
	n.logger.Info("election timeout, starting election", "term", n.currentTerm)

	if len(n.votesGranted) >= n.quorum() { // single-node cluster
		hook := n.becomeLeaderLocked()
		n.mu.Unlock()
		hook()
		return
	}

	args := &RequestVoteArgs{
		Term:         n.currentTerm,
		CandidateID:  n.id,
		LastLogIndex: n.lastIndexLocked(),
		LastLogTerm:  n.lastTermLocked(),
	}
	// The ticker goroutine (counted in wg) holds the WaitGroup above zero,
	// so adding here cannot race with Stop's Wait.
	n.wg.Add(len(n.peers))
	n.mu.Unlock()
	for _, p := range n.peers {
		go n.requestVote(p, args)
	}
}

func (n *Node) requestVote(peer string, args *RequestVoteArgs) {
	defer n.wg.Done()
	ctx, cancel := context.WithTimeout(n.baseCtx, n.cfg.RPCTimeout)
	reply, err := n.transport.RequestVote(ctx, peer, args)
	cancel()
	if err != nil {
		n.logger.Debug("RequestVote failed", "peer", peer, "err", err)
		return
	}

	n.mu.Lock()
	if n.fatal != nil || n.stopped() {
		n.mu.Unlock()
		return
	}
	if reply.Term > n.currentTerm {
		_ = n.becomeFollowerLocked(reply.Term, "")
		n.mu.Unlock()
		return
	}
	// Ignore replies to an election we are no longer running.
	if n.role != Candidate || n.currentTerm != args.Term || !reply.VoteGranted {
		n.mu.Unlock()
		return
	}
	n.votesGranted[peer] = true
	if len(n.votesGranted) < n.quorum() {
		n.mu.Unlock()
		return
	}
	hook := n.becomeLeaderLocked()
	n.mu.Unlock()
	hook()
}

// becomeLeaderLocked initialises leader state and appends a no-op entry for
// the new term. It returns a hook to run once the lock is released.
func (n *Node) becomeLeaderLocked() func() {
	n.role = Leader
	n.leaderID = n.id
	last := n.lastIndexLocked()
	n.nextIndex = make(map[string]uint64, len(n.peers))
	n.matchIndex = make(map[string]uint64, len(n.peers))
	n.lastAck = make(map[string]time.Time, len(n.peers))
	n.ackedSeq = make(map[string]uint64, len(n.peers))
	now := time.Now()
	for _, p := range n.peers {
		n.nextIndex[p] = last + 1
		n.matchIndex[p] = 0
		// Grant a full election timeout before CheckQuorum can fire.
		n.lastAck[p] = now
	}
	n.Metrics.LeaderElected.Add(1)
	n.logger.Info("became leader", "term", n.currentTerm, "last_log_index", last)

	// A leader may only commit entries from its own term (§5.4.2). Appending
	// a no-op immediately lets earlier-term entries commit and gives
	// ReadIndex a current-term commit point.
	noop := LogEntry{Index: last + 1, Term: n.currentTerm, Type: EntryNoop}
	if err := n.storage.TruncateAndAppend(0, []LogEntry{noop}); err != nil {
		n.failLocked(err)
		return func() {}
	}
	n.log = append(n.log, noop)
	n.advanceCommitLocked()
	n.triggerReplicationLocked()
	n.notifyLocked()

	term, id, cb := n.currentTerm, n.id, n.cfg.OnLeader
	return func() {
		if cb != nil {
			cb(term, id)
		}
	}
}

// HandleRequestVote processes an incoming RequestVote RPC (§5.2, §5.4.1).
func (n *Node) HandleRequestVote(args *RequestVoteArgs) (*RequestVoteReply, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.fatal != nil || n.stopped() {
		return nil, ErrStopped
	}
	if args.Term > n.currentTerm {
		if err := n.becomeFollowerLocked(args.Term, ""); err != nil {
			return nil, err
		}
	}
	reply := &RequestVoteReply{Term: n.currentTerm}
	if args.Term < n.currentTerm {
		return reply, nil
	}
	// Election restriction: only vote for a candidate whose log is at least
	// as up-to-date as ours, which guarantees Leader Completeness.
	upToDate := args.LastLogTerm > n.lastTermLocked() ||
		(args.LastLogTerm == n.lastTermLocked() && args.LastLogIndex >= n.lastIndexLocked())
	if (n.votedFor == "" || n.votedFor == args.CandidateID) && upToDate {
		prev := n.votedFor
		n.votedFor = args.CandidateID
		if err := n.persistHardStateLocked(); err != nil {
			n.votedFor = prev
			return nil, err
		}
		reply.VoteGranted = true
		n.resetElectionDeadlineLocked()
		n.logger.Info("granted vote", "candidate", args.CandidateID, "term", n.currentTerm)
	}
	return reply, nil
}
