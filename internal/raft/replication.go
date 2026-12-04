package raft

import (
	"context"
	"time"
)

// replicator owns replication to a single peer. Running one goroutine per
// peer bounds the number of in-flight AppendEntries RPCs to one per peer and
// keeps retries paced by the heartbeat interval.
func (n *Node) replicator(peer string) {
	defer n.wg.Done()
	timer := time.NewTimer(n.cfg.HeartbeatInterval)
	defer timer.Stop()
	for {
		select {
		case <-n.stopCh:
			return
		case <-n.triggers[peer]:
		case <-timer.C:
		}
		// Keep sending while there is more to replicate or a mismatch to
		// resolve; every iteration either makes progress or exits.
		for !n.stopped() {
			args, seq, ok := n.buildAppendEntries(peer)
			if !ok {
				break
			}
			ctx, cancel := context.WithTimeout(n.baseCtx, n.cfg.RPCTimeout)
			reply, err := n.transport.AppendEntries(ctx, peer, args)
			cancel()
			if err != nil {
				n.logger.Debug("AppendEntries failed", "peer", peer, "err", err)
				break // retried on the next heartbeat
			}
			if !n.handleAppendEntriesReply(peer, args, seq, reply) {
				break
			}
		}
		timer.Reset(n.cfg.HeartbeatInterval)
	}
}

// buildAppendEntries prepares the next AppendEntries for peer. It returns
// ok=false when this node is not the leader.
func (n *Node) buildAppendEntries(peer string) (*AppendEntriesArgs, uint64, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.role != Leader || n.fatal != nil {
		return nil, 0, false
	}
	next := n.nextIndex[peer]
	last := n.lastIndexLocked()
	if next < 1 {
		next = 1
	}
	if next > last+1 {
		next = last + 1
	}
	prev := next - 1
	end := last
	if end-next+1 > uint64(n.cfg.MaxEntriesPerAppend) {
		end = next + uint64(n.cfg.MaxEntriesPerAppend) - 1
	}
	var entries []LogEntry
	if next <= end {
		entries = append([]LogEntry(nil), n.log[next:end+1]...)
	}
	return &AppendEntriesArgs{
		Term:         n.currentTerm,
		LeaderID:     n.id,
		PrevLogIndex: prev,
		PrevLogTerm:  n.log[prev].Term,
		Entries:      entries,
		LeaderCommit: n.commitIndex,
	}, n.readSeq, true
}

// handleAppendEntriesReply updates leader state from a follower's reply and
// reports whether another AppendEntries should be sent immediately.
func (n *Node) handleAppendEntriesReply(peer string, args *AppendEntriesArgs, seq uint64, reply *AppendEntriesReply) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	if reply.Term > n.currentTerm {
		n.logger.Info("discovered higher term from follower", "peer", peer, "term", reply.Term)
		_ = n.becomeFollowerLocked(reply.Term, "")
		n.resetElectionDeadlineLocked()
		return false
	}
	// Drop replies from an older term or after losing leadership.
	if n.role != Leader || args.Term != n.currentTerm {
		return false
	}
	// Any reply in our term proves the follower still accepts us as leader.
	n.lastAck[peer] = time.Now()
	if seq > n.ackedSeq[peer] {
		n.ackedSeq[peer] = seq
		n.notifyLocked()
	}

	if reply.Success {
		match := args.PrevLogIndex + uint64(len(args.Entries))
		if match > n.matchIndex[peer] {
			n.matchIndex[peer] = match
			n.advanceCommitLocked()
		}
		if match+1 > n.nextIndex[peer] {
			n.nextIndex[peer] = match + 1
		}
		return n.nextIndex[peer] <= n.lastIndexLocked()
	}

	// Log mismatch: back nextIndex up using the follower's conflict hint.
	if args.PrevLogIndex == 0 {
		return false // index 0 always matches; nothing sensible to retry
	}
	newNext := reply.ConflictIndex
	if reply.ConflictTerm != 0 {
		// If we have entries from ConflictTerm, resume after our last one.
		for i := n.lastIndexLocked(); i > 0; i-- {
			if n.log[i].Term == reply.ConflictTerm {
				newNext = i + 1
				break
			}
			if n.log[i].Term < reply.ConflictTerm {
				break
			}
		}
	}
	// Always make strict progress backwards, never below matchIndex+1.
	if newNext == 0 || newNext > args.PrevLogIndex {
		newNext = args.PrevLogIndex
	}
	if newNext <= n.matchIndex[peer] {
		newNext = n.matchIndex[peer] + 1
	}
	n.nextIndex[peer] = newNext
	return true
}

// advanceCommitLocked advances the leader's commitIndex to the highest index
// stored on a majority whose entry is from the current term (§5.3, §5.4.2).
// Entries from earlier terms are committed only indirectly.
func (n *Node) advanceCommitLocked() {
	if n.role != Leader {
		return
	}
	for idx := n.lastIndexLocked(); idx > n.commitIndex; idx-- {
		if n.log[idx].Term != n.currentTerm {
			// Terms never decrease along the log, so no lower index can
			// carry the current term either.
			return
		}
		count := 1 // the leader itself
		for _, p := range n.peers {
			if n.matchIndex[p] >= idx {
				count++
			}
		}
		if count >= n.quorum() {
			n.commitIndex = idx
			n.notifyLocked()
			n.signalApply()
			return
		}
	}
}

// HandleAppendEntries processes an incoming AppendEntries RPC (§5.3).
func (n *Node) HandleAppendEntries(args *AppendEntriesArgs) (*AppendEntriesReply, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.fatal != nil || n.stopped() {
		return nil, ErrStopped
	}
	if args.Term < n.currentTerm {
		return &AppendEntriesReply{Term: n.currentTerm}, nil
	}
	if args.Term > n.currentTerm || n.role != Follower || n.leaderID != args.LeaderID {
		if n.role == Leader && args.Term == n.currentTerm {
			// Two leaders in one term would violate Election Safety.
			n.logger.Error("SAFETY: AppendEntries from another leader in same term",
				"term", args.Term, "other", args.LeaderID)
			return &AppendEntriesReply{Term: n.currentTerm}, nil
		}
		if err := n.becomeFollowerLocked(args.Term, args.LeaderID); err != nil {
			return nil, err
		}
	}
	n.resetElectionDeadlineLocked()
	reply := &AppendEntriesReply{Term: n.currentTerm}

	last := n.lastIndexLocked()
	if args.PrevLogIndex > last {
		reply.ConflictIndex = last + 1
		return reply, nil
	}
	if t := n.log[args.PrevLogIndex].Term; t != args.PrevLogTerm {
		reply.ConflictTerm = t
		first := args.PrevLogIndex
		for first > 1 && n.log[first-1].Term == t {
			first--
		}
		reply.ConflictIndex = first
		return reply, nil
	}

	// Find the first entry that is new or conflicts with ours. Entries that
	// already match are skipped so that a delayed, shorter AppendEntries can
	// never truncate entries we accepted later.
	var truncateFrom uint64
	var toAppend []LogEntry
	for i, e := range args.Entries {
		idx := args.PrevLogIndex + 1 + uint64(i)
		if idx > last {
			toAppend = args.Entries[i:]
			break
		}
		if n.log[idx].Term != e.Term {
			if idx <= n.commitIndex {
				n.logger.Error("SAFETY: leader tried to overwrite committed entry", "index", idx)
				return nil, ErrStopped
			}
			truncateFrom = idx
			toAppend = args.Entries[i:]
			break
		}
	}
	if len(toAppend) > 0 {
		// Persist before mutating memory and before acknowledging.
		if err := n.storage.TruncateAndAppend(truncateFrom, toAppend); err != nil {
			n.failLocked(err)
			return nil, err
		}
		if truncateFrom > 0 {
			n.logger.Info("truncated conflicting log suffix", "from", truncateFrom, "old_last", last)
			n.log = n.log[:truncateFrom]
			for idx, w := range n.waiters {
				if idx >= truncateFrom {
					w.ch <- ApplyResult{Err: ErrLeadershipLost}
					delete(n.waiters, idx)
				}
			}
		}
		n.log = append(n.log, toAppend...)
	}

	// Only entries known to match the leader's log may be committed: the
	// last new entry, not our (possibly longer, stale) log end.
	if args.LeaderCommit > n.commitIndex {
		lastNew := args.PrevLogIndex + uint64(len(args.Entries))
		newCommit := args.LeaderCommit
		if lastNew < newCommit {
			newCommit = lastNew
		}
		if newCommit > n.commitIndex {
			n.commitIndex = newCommit
			n.notifyLocked()
			n.signalApply()
		}
	}
	reply.Success = true
	return reply, nil
}

// Propose appends a command to the leader's log and blocks until it is
// committed by a majority and applied to the local state machine, returning
// the state machine's result. It never reports success for an entry that
// was not committed.
//
// Errors: *NotLeaderError (nothing was appended), ErrLeadershipLost (the
// entry was discarded), ErrTimeout (ctx expired; the entry may still
// commit), ErrStopped.
func (n *Node) Propose(ctx context.Context, command []byte) (ApplyResult, uint64, error) {
	n.mu.Lock()
	if n.fatal != nil || n.stopped() {
		n.mu.Unlock()
		return ApplyResult{}, 0, ErrStopped
	}
	if n.role != Leader {
		leader := n.leaderID
		n.mu.Unlock()
		return ApplyResult{}, 0, &NotLeaderError{LeaderID: leader}
	}
	entry := LogEntry{
		Index:   n.lastIndexLocked() + 1,
		Term:    n.currentTerm,
		Type:    EntryCommand,
		Command: append([]byte(nil), command...),
	}
	if err := n.storage.TruncateAndAppend(0, []LogEntry{entry}); err != nil {
		n.failLocked(err)
		n.mu.Unlock()
		n.Metrics.ProposalsFailed.Add(1)
		return ApplyResult{}, 0, ErrStopped
	}
	n.log = append(n.log, entry)
	w := &waiter{term: entry.Term, ch: make(chan ApplyResult, 1)}
	n.waiters[entry.Index] = w
	n.advanceCommitLocked() // single-node clusters commit immediately
	n.triggerReplicationLocked()
	n.mu.Unlock()

	select {
	case res := <-w.ch:
		if res.Err != nil && (res.Err == ErrLeadershipLost || res.Err == ErrStopped) {
			n.Metrics.ProposalsFailed.Add(1)
			return ApplyResult{}, entry.Index, res.Err
		}
		n.Metrics.ProposalsOK.Add(1)
		return res, entry.Index, nil
	case <-ctx.Done():
		n.mu.Lock()
		if cur, ok := n.waiters[entry.Index]; ok && cur == w {
			delete(n.waiters, entry.Index)
		}
		n.mu.Unlock()
		n.Metrics.ProposalsFailed.Add(1)
		return ApplyResult{}, entry.Index, ErrTimeout
	}
}

// ReadIndex implements the ReadIndex protocol (Raft dissertation §6.4): it
// returns once the local state machine reflects every write committed before
// the call, after confirming with a majority that this node is still the
// leader. Reading the state machine afterwards is linearizable.
func (n *Node) ReadIndex(ctx context.Context) (uint64, error) {
	idx, err := n.readIndex(ctx)
	if err != nil {
		n.Metrics.ReadIndexFailed.Add(1)
	} else {
		n.Metrics.ReadIndexOK.Add(1)
	}
	return idx, err
}

func (n *Node) readIndex(ctx context.Context) (uint64, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	// wait releases the lock until the state changes or ctx expires.
	wait := func() error {
		ch := n.stateCh
		n.mu.Unlock()
		defer n.mu.Lock()
		select {
		case <-ch:
			return nil
		case <-ctx.Done():
			return ErrTimeout
		case <-n.stopCh:
			return ErrStopped
		}
	}
	notLeader := func() error {
		if n.fatal != nil || n.stopped() {
			return ErrStopped
		}
		return &NotLeaderError{LeaderID: n.leaderID}
	}

	if n.role != Leader {
		return 0, notLeader()
	}
	term := n.currentTerm
	// 1. The leader must have committed an entry in its term (its no-op) so
	//    that its commitIndex is at least as large as any previous leader's.
	for n.log[n.commitIndex].Term != term {
		if err := wait(); err != nil {
			return 0, err
		}
		if n.role != Leader || n.currentTerm != term {
			return 0, notLeader()
		}
	}
	readIdx := n.commitIndex

	// 2. Confirm leadership: a majority must answer a heartbeat sent after
	//    this read started.
	n.readSeq++
	seq := n.readSeq
	n.triggerReplicationLocked()
	for {
		if n.role != Leader || n.currentTerm != term {
			return 0, notLeader()
		}
		acks := 1
		for _, p := range n.peers {
			if n.ackedSeq[p] >= seq {
				acks++
			}
		}
		if acks >= n.quorum() {
			break
		}
		if err := wait(); err != nil {
			return 0, err
		}
	}

	// 3. Wait for the state machine to catch up to the read index.
	for n.lastApplied < readIdx {
		if n.fatal != nil {
			return 0, ErrStopped
		}
		if err := wait(); err != nil {
			return 0, err
		}
	}
	return readIdx, nil
}
