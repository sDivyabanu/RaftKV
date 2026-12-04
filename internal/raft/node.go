package raft

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

// Config configures a Raft node.
type Config struct {
	// ID uniquely identifies this node in the cluster.
	ID string
	// Peers lists the IDs of every other cluster member.
	Peers []string
	// ElectionTimeout is the minimum election timeout. Each election waits a
	// random duration in [ElectionTimeout, 2*ElectionTimeout).
	ElectionTimeout time.Duration
	// HeartbeatInterval is how often an idle leader sends AppendEntries.
	HeartbeatInterval time.Duration
	// RPCTimeout bounds every outgoing RPC.
	RPCTimeout time.Duration
	// MaxEntriesPerAppend caps the entries carried by one AppendEntries.
	MaxEntriesPerAppend int
	// Logger receives structured logs. Defaults to slog.Default().
	Logger *slog.Logger
	// OnLeader, when set, is called (without locks held) each time this node
	// becomes leader. Used by tests to check Election Safety.
	OnLeader func(term uint64, id string)
}

func (c *Config) setDefaults() error {
	if c.ID == "" {
		return errors.New("raft: config: ID is required")
	}
	for _, p := range c.Peers {
		if p == c.ID {
			return fmt.Errorf("raft: config: peer list contains self (%s)", p)
		}
		if p == "" {
			return errors.New("raft: config: empty peer ID")
		}
	}
	if c.ElectionTimeout <= 0 {
		c.ElectionTimeout = 500 * time.Millisecond
	}
	if c.HeartbeatInterval <= 0 {
		c.HeartbeatInterval = 100 * time.Millisecond
	}
	if c.HeartbeatInterval >= c.ElectionTimeout {
		return errors.New("raft: config: heartbeat interval must be shorter than election timeout")
	}
	if c.RPCTimeout <= 0 {
		c.RPCTimeout = c.ElectionTimeout / 2
	}
	if c.MaxEntriesPerAppend <= 0 {
		c.MaxEntriesPerAppend = 256
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	return nil
}

type waiter struct {
	term uint64
	ch   chan ApplyResult // buffered(1)
}

// Metrics are monotonically increasing counters exported for /metrics.
type Metrics struct {
	ElectionsStarted atomic.Uint64
	LeaderElected    atomic.Uint64
	ProposalsOK      atomic.Uint64
	ProposalsFailed  atomic.Uint64
	ReadIndexOK      atomic.Uint64
	ReadIndexFailed  atomic.Uint64
}

// Node is a single Raft participant. All mutable state is guarded by mu.
// Storage writes happen while holding mu so that the in-memory state never
// runs ahead of what is durable.
type Node struct {
	cfg       Config
	id        string
	peers     []string
	transport Transport
	storage   Storage
	fsm       StateMachine
	logger    *slog.Logger
	Metrics   Metrics

	mu          sync.Mutex
	role        Role
	currentTerm uint64
	votedFor    string
	leaderID    string
	log         []LogEntry // log[0] is a sentinel {Index:0, Term:0}
	commitIndex uint64
	lastApplied uint64

	electionDeadline time.Time
	votesGranted     map[string]bool

	// Leader-only volatile state, reinitialised on election.
	nextIndex  map[string]uint64
	matchIndex map[string]uint64
	lastAck    map[string]time.Time // last response in the current term
	ackedSeq   map[string]uint64    // highest read sequence acknowledged
	readSeq    uint64

	waiters map[uint64]*waiter
	// stateCh is closed and replaced whenever commit/apply/ack/role state
	// changes, waking every goroutine blocked in ReadIndex.
	stateCh chan struct{}
	fatal   error
	rng     *rand.Rand

	applyCh  chan struct{}
	triggers map[string]chan struct{}

	started  bool
	stopCh   chan struct{}
	stopOnce sync.Once
	baseCtx  context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup
}

// New constructs a node and restores its persistent state from storage. It
// does not start any goroutines; call Start.
func New(cfg Config, transport Transport, storage Storage, fsm StateMachine) (*Node, error) {
	if err := cfg.setDefaults(); err != nil {
		return nil, err
	}
	hs, err := storage.LoadHardState()
	if err != nil {
		return nil, fmt.Errorf("raft: load hard state: %w", err)
	}
	entries, err := storage.LoadLog()
	if err != nil {
		return nil, fmt.Errorf("raft: load log: %w", err)
	}
	log := make([]LogEntry, 0, len(entries)+1)
	log = append(log, LogEntry{})
	for i, e := range entries {
		if e.Index != uint64(i+1) {
			return nil, fmt.Errorf("raft: corrupt log: entry %d has index %d", i+1, e.Index)
		}
		if e.Term < log[len(log)-1].Term {
			return nil, fmt.Errorf("raft: corrupt log: term decreases at index %d", e.Index)
		}
		log = append(log, e)
	}
	applied := fsm.LastApplied()
	if applied > uint64(len(log)-1) {
		return nil, fmt.Errorf("raft: state machine applied index %d beyond log end %d", applied, len(log)-1)
	}

	ctx, cancel := context.WithCancel(context.Background())
	n := &Node{
		cfg:         cfg,
		id:          cfg.ID,
		peers:       append([]string(nil), cfg.Peers...),
		transport:   transport,
		storage:     storage,
		fsm:         fsm,
		logger:      cfg.Logger.With("node", cfg.ID),
		role:        Follower,
		currentTerm: hs.CurrentTerm,
		votedFor:    hs.VotedFor,
		log:         log,
		// Entries the state machine has applied were committed, so the
		// commit index can safely start there.
		commitIndex: applied,
		lastApplied: applied,
		waiters:     make(map[uint64]*waiter),
		stateCh:     make(chan struct{}),
		rng:         rand.New(rand.NewSource(time.Now().UnixNano() ^ int64(len(cfg.ID))<<32)),
		applyCh:     make(chan struct{}, 1),
		triggers:    make(map[string]chan struct{}),
		stopCh:      make(chan struct{}),
		baseCtx:     ctx,
		cancel:      cancel,
	}
	for _, p := range n.peers {
		n.triggers[p] = make(chan struct{}, 1)
	}
	n.resetElectionDeadlineLocked()
	n.logger.Info("raft node restored",
		"term", n.currentTerm, "voted_for", n.votedFor,
		"last_log_index", n.lastIndexLocked(), "last_applied", applied)
	return n, nil
}

// Start launches the node's background goroutines.
func (n *Node) Start() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.started {
		return
	}
	n.started = true
	n.wg.Add(2 + len(n.peers))
	go n.ticker()
	go n.applier()
	for _, p := range n.peers {
		go n.replicator(p)
	}
}

// Stop shuts the node down and waits for all its goroutines to exit.
// Pending proposals fail with ErrStopped. It is safe to call more than once.
func (n *Node) Stop() {
	n.stopOnce.Do(func() {
		close(n.stopCh)
		n.cancel()
		n.wg.Wait()
		n.mu.Lock()
		for idx, w := range n.waiters {
			w.ch <- ApplyResult{Err: ErrStopped}
			delete(n.waiters, idx)
		}
		n.role = Follower
		n.leaderID = ""
		n.notifyLocked()
		n.mu.Unlock()
		n.logger.Info("raft node stopped")
	})
}

func (n *Node) stopped() bool {
	select {
	case <-n.stopCh:
		return true
	default:
		return false
	}
}

// ID returns the node's ID.
func (n *Node) ID() string { return n.id }

// ---------------------------------------------------------------------------
// helpers (all *Locked helpers require n.mu)

func (n *Node) lastIndexLocked() uint64 { return n.log[len(n.log)-1].Index }
func (n *Node) lastTermLocked() uint64  { return n.log[len(n.log)-1].Term }

func (n *Node) clusterSize() int { return len(n.peers) + 1 }
func (n *Node) quorum() int      { return n.clusterSize()/2 + 1 }

func (n *Node) randomElectionTimeoutLocked() time.Duration {
	base := n.cfg.ElectionTimeout
	return base + time.Duration(n.rng.Int63n(int64(base)))
}

func (n *Node) resetElectionDeadlineLocked() {
	n.electionDeadline = time.Now().Add(n.randomElectionTimeoutLocked())
}

// notifyLocked wakes every goroutine waiting on a state change.
func (n *Node) notifyLocked() {
	close(n.stateCh)
	n.stateCh = make(chan struct{})
}

func (n *Node) signalApply() {
	select {
	case n.applyCh <- struct{}{}:
	default:
	}
}

func (n *Node) triggerReplicationLocked() {
	for _, ch := range n.triggers {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// persistHardStateLocked writes term and vote. A failure is fatal: Raft's
// safety depends on never forgetting a term or vote.
func (n *Node) persistHardStateLocked() error {
	err := n.storage.SaveHardState(HardState{CurrentTerm: n.currentTerm, VotedFor: n.votedFor})
	if err != nil {
		n.failLocked(fmt.Errorf("persist hard state: %w", err))
	}
	return err
}

// failLocked halts the node after an unrecoverable error (storage failure).
// The node stops campaigning, leading and accepting entries.
func (n *Node) failLocked(err error) {
	if n.fatal != nil {
		return
	}
	n.fatal = err
	n.role = Follower
	n.leaderID = ""
	for idx, w := range n.waiters {
		w.ch <- ApplyResult{Err: ErrStopped}
		delete(n.waiters, idx)
	}
	n.notifyLocked()
	n.logger.Error("raft node halted after fatal error", "err", err)
}

// becomeFollowerLocked moves to a (possibly) newer term as follower.
func (n *Node) becomeFollowerLocked(term uint64, leader string) error {
	prev := n.role
	if term > n.currentTerm {
		n.currentTerm = term
		n.votedFor = ""
		if err := n.persistHardStateLocked(); err != nil {
			return err
		}
	}
	n.role = Follower
	n.leaderID = leader
	if prev != Follower {
		n.logger.Info("stepped down to follower", "term", n.currentTerm, "from", prev.String())
	}
	n.notifyLocked()
	return nil
}

// ---------------------------------------------------------------------------
// Status

// PeerProgress is the leader's view of one follower.
type PeerProgress struct {
	ID         string `json:"id"`
	NextIndex  uint64 `json:"next_index"`
	MatchIndex uint64 `json:"match_index"`
	LastAckMS  int64  `json:"last_ack_ms_ago"`
}

// Status is a point-in-time snapshot of the node's Raft state.
type Status struct {
	ID           string         `json:"id"`
	Role         Role           `json:"role"`
	Term         uint64         `json:"term"`
	VotedFor     string         `json:"voted_for"`
	LeaderID     string         `json:"leader_id"`
	CommitIndex  uint64         `json:"commit_index"`
	LastApplied  uint64         `json:"last_applied"`
	LastLogIndex uint64         `json:"last_log_index"`
	LastLogTerm  uint64         `json:"last_log_term"`
	Peers        []string       `json:"peers"`
	Progress     []PeerProgress `json:"progress,omitempty"`
	Healthy      bool           `json:"healthy"`
	Error        string         `json:"error,omitempty"`
}

// Status returns a snapshot of the node's state.
func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	s := Status{
		ID:           n.id,
		Role:         n.role,
		Term:         n.currentTerm,
		VotedFor:     n.votedFor,
		LeaderID:     n.leaderID,
		CommitIndex:  n.commitIndex,
		LastApplied:  n.lastApplied,
		LastLogIndex: n.lastIndexLocked(),
		LastLogTerm:  n.lastTermLocked(),
		Peers:        append([]string(nil), n.peers...),
		Healthy:      n.fatal == nil && !n.stopped(),
	}
	if n.fatal != nil {
		s.Error = "node halted after storage failure"
	}
	if n.role == Leader {
		now := time.Now()
		for _, p := range n.peers {
			s.Progress = append(s.Progress, PeerProgress{
				ID:         p,
				NextIndex:  n.nextIndex[p],
				MatchIndex: n.matchIndex[p],
				LastAckMS:  now.Sub(n.lastAck[p]).Milliseconds(),
			})
		}
	}
	return s
}

// LogEntries returns a copy of the entries in [from, lastIndex]. Intended for
// tests and debugging.
func (n *Node) LogEntries(from uint64) []LogEntry {
	n.mu.Lock()
	defer n.mu.Unlock()
	if from < 1 {
		from = 1
	}
	if from > n.lastIndexLocked() {
		return nil
	}
	return append([]LogEntry(nil), n.log[from:]...)
}

// ---------------------------------------------------------------------------
// background loops

// ticker drives election timeouts and the leader's CheckQuorum.
func (n *Node) ticker() {
	defer n.wg.Done()
	tick := n.cfg.HeartbeatInterval / 2
	if tick > 20*time.Millisecond {
		tick = 20 * time.Millisecond
	}
	t := time.NewTicker(tick)
	defer t.Stop()
	for {
		select {
		case <-n.stopCh:
			return
		case <-t.C:
		}
		n.mu.Lock()
		if n.fatal != nil {
			n.mu.Unlock()
			continue
		}
		now := time.Now()
		switch n.role {
		case Leader:
			n.checkQuorumLocked(now)
			n.mu.Unlock()
		default:
			if now.After(n.electionDeadline) {
				n.startElectionLocked() // unlocks
			} else {
				n.mu.Unlock()
			}
		}
	}
}

// checkQuorumLocked makes a leader step down when it has not heard from a
// majority within an election timeout. Without it, a leader cut off in a
// minority partition would keep believing it leads (it could never commit,
// but clients would keep waiting on it).
func (n *Node) checkQuorumLocked(now time.Time) {
	active := 1
	for _, p := range n.peers {
		if now.Sub(n.lastAck[p]) < n.cfg.ElectionTimeout {
			active++
		}
	}
	if active < n.quorum() {
		n.logger.Warn("leader lost contact with majority, stepping down", "term", n.currentTerm, "reachable", active)
		_ = n.becomeFollowerLocked(n.currentTerm, "")
		n.resetElectionDeadlineLocked()
	}
}

// applier applies committed entries to the state machine in log order.
func (n *Node) applier() {
	defer n.wg.Done()
	for {
		select {
		case <-n.stopCh:
			return
		case <-n.applyCh:
		}
		for {
			n.mu.Lock()
			if n.fatal != nil || n.lastApplied >= n.commitIndex {
				n.mu.Unlock()
				break
			}
			from, to := n.lastApplied+1, n.commitIndex
			if to-from+1 > 512 {
				to = from + 511
			}
			batch := append([]LogEntry(nil), n.log[from:to+1]...)
			n.mu.Unlock()

			// Apply outside the lock: only this goroutine advances
			// lastApplied, and committed entries are never truncated.
			results, err := n.fsm.Apply(batch)
			n.mu.Lock()
			if err == nil && len(results) != len(batch) {
				err = fmt.Errorf("state machine returned %d results for %d entries", len(results), len(batch))
			}
			if err != nil {
				n.failLocked(fmt.Errorf("apply entries %d-%d: %w", from, to, err))
				n.mu.Unlock()
				return
			}
			n.lastApplied = to
			for i, e := range batch {
				w, ok := n.waiters[e.Index]
				if !ok {
					continue
				}
				delete(n.waiters, e.Index)
				if w.term == e.Term {
					w.ch <- results[i]
				} else {
					w.ch <- ApplyResult{Err: ErrLeadershipLost}
				}
			}
			n.notifyLocked()
			n.mu.Unlock()
		}
	}
}
