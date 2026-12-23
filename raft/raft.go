// Package raft implements the Raft consensus algorithm from scratch: leader
// election with PreVote, log replication, persistence, snapshot-based log
// compaction and linearizable reads, following "In Search of an
// Understandable Consensus Algorithm" (Ongaro & Ousterhout, 2014) and
// Ongaro's thesis.
//
// One mutex guards the whole node. The goroutines around it are the ticker
// (election timeouts, heartbeats, quorum checks), one replicator per peer, and
// the applier, which is the only sender on the apply channel.
package raft

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

type State int

const (
	Follower State = iota
	Candidate
	Leader
	PreCandidate // asking whether an election could be won, term untouched
)

func (s State) String() string {
	switch s {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	case PreCandidate:
		return "PreCandidate"
	}
	return "Unknown"
}

const (
	// Election timeouts are randomized in [electionTimeoutMin, electionTimeoutMax).
	electionTimeoutMin = 250 * time.Millisecond
	electionTimeoutMax = 500 * time.Millisecond
	heartbeatInterval  = 75 * time.Millisecond
	tickInterval       = 20 * time.Millisecond

	// A leader that hasn't heard from a majority for this long steps down.
	quorumTimeout = 2 * electionTimeoutMax

	maxAppendEntries = 1024
	maxAppendBytes   = 1 << 20
	maxApplyWindow   = 1024
)

var ErrNotLeader = errors.New("raft: not the leader")

type Entry struct {
	Index uint64
	Term  uint64
	Data  []byte
}

// ApplyMsg delivers either a committed entry or a snapshot the state machine
// must reset itself to. Messages arrive in strict log order.
type ApplyMsg struct {
	CommandValid bool
	Command      []byte
	CommandIndex uint64
	CommandTerm  uint64

	SnapshotValid bool
	Snapshot      []byte
	SnapshotIndex uint64
	SnapshotTerm  uint64
}

type RequestVoteArgs struct {
	Term         uint64
	CandidateID  uint64
	LastLogIndex uint64
	LastLogTerm  uint64
	PreVote      bool
}

type RequestVoteReply struct {
	Term        uint64
	VoteGranted bool
}

type AppendEntriesArgs struct {
	Term         uint64
	LeaderID     uint64
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []Entry
	LeaderCommit uint64
}

type AppendEntriesReply struct {
	Term    uint64
	Success bool
	// Fast conflict backtracking (§5.3): the conflicting term and its first
	// index, or term 0 and the index after the log's end if it is too short.
	ConflictTerm  uint64
	ConflictIndex uint64
}

type InstallSnapshotArgs struct {
	Term              uint64
	LeaderID          uint64
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
	Data              []byte
}

type InstallSnapshotReply struct {
	Term uint64
}

// Transport sends RPCs to peers.
type Transport interface {
	RequestVote(peer uint64, args *RequestVoteArgs) (*RequestVoteReply, error)
	AppendEntries(peer uint64, args *AppendEntriesArgs) (*AppendEntriesReply, error)
	InstallSnapshot(peer uint64, args *InstallSnapshotArgs) (*InstallSnapshotReply, error)
}

// Event types reported to an observer.
const (
	EventPreVote           = "pre_vote"
	EventElection          = "election"
	EventVoteGranted       = "vote_granted"
	EventVoteReceived      = "vote_received"
	EventLeader            = "leader"
	EventStepDown          = "step_down"
	EventFollowing         = "following"
	EventTruncate          = "truncate"
	EventSnapshot          = "snapshot"
	EventSnapshotSent      = "snapshot_sent"
	EventSnapshotInstalled = "snapshot_installed"
	EventPeerDown          = "peer_down"
	EventPeerUp            = "peer_up"

	EventAppended = "appended" // Index is durable on this node
	EventAcked    = "acked"    // Peer stores everything through Index
	EventCommit   = "commit"   // everything through Index is committed
)

type Event struct {
	Time  time.Time `json:"time"`
	Type  string    `json:"type"`
	Term  uint64    `json:"term"`
	Index uint64    `json:"index,omitempty"`
	Peer  uint64    `json:"peer,omitempty"`
	Note  string    `json:"note,omitempty"`
}

type Option func(*Raft)

// WithTrailingLogs keeps n entries in the log below each snapshot, so that
// followers slightly behind catch up from the log instead of a full snapshot.
func WithTrailingLogs(n uint64) Option {
	return func(rf *Raft) { rf.trailing = n }
}

// WithObserver calls fn for every Event. It runs with the node's lock held:
// fn must be quick and must not call back into Raft.
func WithObserver(fn func(Event)) Option {
	return func(rf *Raft) { rf.observer = fn }
}

// WithStepDown calls fn whenever this node stops being the leader of term. The
// same restrictions as for an observer apply.
func WithStepDown(fn func(term uint64)) Option {
	return func(rf *Raft) { rf.onStepDown = fn }
}

// peerState is what a leader tracks about one follower.
type peerState struct {
	next  uint64
	match uint64

	sentCommit   uint64 // commit index the peer has been told about
	ackedRead    uint64 // latest readSeq the peer confirmed our leadership for
	lastContact  time.Time
	heartbeatDue bool
	paused       bool // last RPC failed; only heartbeats go out until one succeeds
	snapshotting bool

	cond *sync.Cond
}

type readRequest struct {
	seq   uint64
	index uint64
	err   error
	done  chan struct{}
}

// Raft is a single consensus node.
type Raft struct {
	mu         sync.Mutex
	snapMu     sync.Mutex // serializes snapshot writes; taken before mu
	id         uint64
	ids        []uint64 // every node including self
	transport  Transport
	storage    Storage
	trailing   uint64
	observer   func(Event)
	onStepDown func(term uint64)

	// Persistent
	currentTerm uint64
	votedFor    uint64 // 0 = none
	log         []Entry

	// The log holds the entries after baseIndex; the rest is compacted. The
	// stored snapshot covers at least baseIndex.
	baseIndex uint64
	baseTerm  uint64
	snapshot  SnapshotMeta

	state         State
	leading       atomic.Bool // state == Leader, readable without the lock
	commitIndex   uint64
	lastApplied   uint64
	delivered     atomic.Uint64 // like lastApplied, but updated within a batch
	leaderID      uint64        // 0 = unknown
	leaderContact time.Time

	peers   map[uint64]*peerState
	readSeq uint64
	reads   []*readRequest

	electionDeadline time.Time
	lastHeartbeat    time.Time
	applyCond        *sync.Cond
	applyCh          chan ApplyMsg
	pendingSnapshot  *ApplyMsg
	killed           bool
	done             chan struct{}
}

// New starts a node. IDs must be >= 1 and ids must include id. The caller has
// to keep consuming applyCh.
func New(id uint64, ids []uint64, transport Transport, storage Storage, applyCh chan ApplyMsg, opts ...Option) (*Raft, error) {
	if id == 0 {
		return nil, fmt.Errorf("raft: node IDs must be >= 1")
	}
	rf := &Raft{
		id:        id,
		ids:       append([]uint64(nil), ids...),
		transport: transport,
		storage:   storage,
		peers:     make(map[uint64]*peerState),
		applyCh:   applyCh,
		done:      make(chan struct{}),
	}
	for _, opt := range opts {
		opt(rf)
	}
	rf.applyCond = sync.NewCond(&rf.mu)
	for _, p := range rf.ids {
		if p != rf.id {
			rf.peers[p] = &peerState{cond: sync.NewCond(&rf.mu)}
		}
	}
	if len(rf.peers) != len(rf.ids)-1 {
		return nil, fmt.Errorf("raft: node %d must appear exactly once in %v", id, ids)
	}

	if err := rf.restore(); err != nil {
		return nil, err
	}
	rf.resetElectionTimer()

	go rf.ticker()
	go rf.applier()
	for p := range rf.peers {
		go rf.replicator(p)
	}
	return rf, nil
}

// Kill stops the node. Once it returns, the node no longer touches its
// storage, except for a Snapshot call still in progress.
func (rf *Raft) Kill() {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.killed {
		return
	}
	rf.killed = true
	rf.leading.Store(false)
	close(rf.done)
	rf.failReads()
	rf.applyCond.Broadcast()
	for _, p := range rf.peers {
		p.cond.Broadcast()
	}
}

func (rf *Raft) emit(typ string, index, peer uint64, note string) {
	if rf.observer != nil {
		rf.observer(Event{Time: time.Now(), Type: typ, Term: rf.currentTerm, Index: index, Peer: peer, Note: note})
	}
}

// --- Log helpers. Everything below runs with mu held unless noted. ---

func (rf *Raft) firstLogIndex() uint64 { return rf.baseIndex + 1 }
func (rf *Raft) lastLogIndex() uint64  { return rf.baseIndex + uint64(len(rf.log)) }

func (rf *Raft) lastLogTerm() uint64 {
	if len(rf.log) == 0 {
		return rf.baseTerm
	}
	return rf.log[len(rf.log)-1].Term
}

// termAt reports false if index is compacted away or past the end.
func (rf *Raft) termAt(index uint64) (uint64, bool) {
	if index == rf.baseIndex {
		return rf.baseTerm, true
	}
	if index < rf.firstLogIndex() || index > rf.lastLogIndex() {
		return 0, false
	}
	return rf.log[index-rf.firstLogIndex()].Term, true
}

func (rf *Raft) entriesFrom(index uint64) []Entry {
	if index > rf.lastLogIndex() {
		return nil
	}
	return append([]Entry(nil), rf.log[index-rf.firstLogIndex():]...)
}

// nextBatch returns the entries from index on that fit in one RPC.
func (rf *Raft) nextBatch(index uint64) []Entry {
	if index > rf.lastLogIndex() {
		return nil
	}
	src := rf.log[index-rf.firstLogIndex():]
	n, size := 0, 0
	for n < len(src) && n < maxAppendEntries {
		size += len(src[n].Data)
		if n > 0 && size > maxAppendBytes {
			break
		}
		n++
	}
	return append([]Entry(nil), src[:n]...)
}

// --- Persistence. A node that can't persist must stop, hence the panics. ---

func (rf *Raft) persistMeta() {
	err := rf.storage.SaveMeta(Meta{
		Term:          rf.currentTerm,
		VotedFor:      rf.votedFor,
		SnapshotIndex: rf.baseIndex,
		SnapshotTerm:  rf.baseTerm,
	})
	if err != nil {
		panic("raft: persist meta: " + err.Error())
	}
}

func (rf *Raft) persistAppend(entries []Entry) {
	if err := rf.storage.AppendLog(entries); err != nil {
		panic("raft: append log: " + err.Error())
	}
}

func (rf *Raft) persistRewrite() {
	if err := rf.storage.RewriteLog(rf.log); err != nil {
		panic("raft: rewrite log: " + err.Error())
	}
}

func (rf *Raft) restore() error {
	meta, stored, err := rf.storage.Load()
	if err != nil {
		return err
	}
	snapMeta, _, err := rf.storage.ReadSnapshot()
	if err != nil {
		return err
	}
	rf.currentTerm = meta.Term
	rf.votedFor = meta.VotedFor
	rf.baseIndex = meta.SnapshotIndex
	rf.baseTerm = meta.SnapshotTerm
	rf.snapshot = snapMeta
	if snapMeta.Index == 0 {
		rf.snapshot = SnapshotMeta{Index: rf.baseIndex, Term: rf.baseTerm}
	}

	// The markers and the log are separate files, so a crash between the two
	// writes can leave entries the snapshot replaced: a prefix it covers, or a
	// whole log that conflicts with it.
	entries := stored
	for len(entries) > 0 && entries[0].Index <= rf.baseIndex {
		if entries[0].Index == rf.baseIndex && entries[0].Term != rf.baseTerm {
			entries = nil
			break
		}
		entries = entries[1:]
	}
	for i, e := range entries {
		if e.Index != rf.baseIndex+1+uint64(i) {
			entries = entries[:i]
			break
		}
	}
	rf.log = append([]Entry(nil), entries...)
	if len(entries) != len(stored) {
		rf.persistRewrite()
	}

	rf.commitIndex = rf.baseIndex
	rf.lastApplied = rf.baseIndex
	rf.delivered.Store(rf.baseIndex)
	return nil
}

// --- Client API (these take the lock themselves) ---

// Start proposes a command and returns its index and term, or false if this
// node isn't the leader. The entry is durable locally when Start returns, and
// committed once a majority has it.
func (rf *Raft) Start(command []byte) (uint64, uint64, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.state != Leader || rf.killed {
		return 0, rf.currentTerm, false
	}
	index := rf.appendLocal(command)
	return index, rf.currentTerm, true
}

func (rf *Raft) appendLocal(command []byte) uint64 {
	entry := Entry{Index: rf.lastLogIndex() + 1, Term: rf.currentTerm, Data: command}
	rf.log = append(rf.log, entry)
	rf.persistAppend([]Entry{entry})
	rf.emit(EventAppended, entry.Index, rf.id, "")
	rf.maybeAdvanceCommit()
	rf.wakeReplicators()
	return entry.Index
}

// ReadIndex returns an index such that a read served once the state machine
// has applied it is linearizable. It proves this node is still the leader by
// waiting for a round of acknowledgements sent after the call (thesis §6.4).
func (rf *Raft) ReadIndex(ctx context.Context) (uint64, error) {
	rf.mu.Lock()
	if rf.state != Leader || rf.killed {
		rf.mu.Unlock()
		return 0, ErrNotLeader
	}
	rf.readSeq++
	req := &readRequest{seq: rf.readSeq, done: make(chan struct{})}
	rf.reads = append(rf.reads, req)
	rf.completeReads()
	rf.wakeReplicators()
	rf.mu.Unlock()

	select {
	case <-req.done:
		return req.index, req.err
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

func (rf *Raft) completeReads() {
	if len(rf.reads) == 0 {
		return
	}
	// Until something from this term commits, the commit index may be behind
	// what earlier leaders already acknowledged.
	if term, ok := rf.termAt(rf.commitIndex); !ok || term != rf.currentTerm {
		return
	}
	confirmed := rf.majority(rf.readSeq, func(p *peerState) uint64 { return p.ackedRead })
	n := 0
	for n < len(rf.reads) && rf.reads[n].seq <= confirmed {
		rf.reads[n].index = rf.commitIndex
		close(rf.reads[n].done)
		n++
	}
	rf.reads = rf.reads[n:]
}

func (rf *Raft) failReads() {
	for _, r := range rf.reads {
		r.err = ErrNotLeader
		close(r.done)
	}
	rf.reads = nil
}

// majority returns the highest value reached by a majority of nodes.
func (rf *Raft) majority(self uint64, of func(*peerState) uint64) uint64 {
	values := []uint64{self}
	for _, p := range rf.peers {
		values = append(values, of(p))
	}
	sort.Slice(values, func(i, j int) bool { return values[i] > values[j] })
	return values[len(values)/2]
}

func (rf *Raft) GetState() (uint64, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.state == Leader
}

// IsLeader is GetState without waiting for the lock, which is held while
// entries are synced to disk.
func (rf *Raft) IsLeader() bool { return rf.leading.Load() }

func (rf *Raft) State() State {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.state
}

// LeaderID returns the current leader as far as this node knows, or 0.
func (rf *Raft) LeaderID() uint64 {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.leaderID
}

func (rf *Raft) CommitIndex() uint64 {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.commitIndex
}

// BaseIndex returns the last index compacted out of the log. A state machine
// behind it can only be repaired from the snapshot.
func (rf *Raft) BaseIndex() uint64 {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.baseIndex
}

type DebugEntry struct {
	Index uint64 `json:"index"`
	Term  uint64 `json:"term"`
	Data  []byte `json:"-"`
}

type DebugPeerProgress struct {
	NextIndex     uint64 `json:"next_index"`
	MatchIndex    uint64 `json:"match_index"`
	LastContactMs int64  `json:"last_contact_ms"`
	Reachable     bool   `json:"reachable"`
	Snapshotting  bool   `json:"snapshotting"`
}

type DebugInfo struct {
	ID              uint64 `json:"id"`
	State           string `json:"state"`
	Term            uint64 `json:"term"`
	VotedFor        uint64 `json:"voted_for"`
	LeaderID        uint64 `json:"leader_id"`
	CommitIndex     uint64 `json:"commit_index"`
	LastApplied     uint64 `json:"last_applied"`
	SnapshotIndex   uint64 `json:"snapshot_index"`
	SnapshotTerm    uint64 `json:"snapshot_term"`
	FirstLogIndex   uint64 `json:"first_log_index"`
	LastLogIndex    uint64 `json:"last_log_index"`
	LogEntryCount   int    `json:"log_entry_count"`
	LeaderContactMs int64  `json:"leader_contact_ms"`

	RecentEntries []DebugEntry                 `json:"recent_entries,omitempty"`
	PeerProgress  map[uint64]DebugPeerProgress `json:"peer_progress,omitempty"` // leader only
}

// Debug returns a consistent view of the node for inspection, with up to
// maxEntries of the most recent log entries.
func (rf *Raft) Debug(maxEntries int) DebugInfo {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	info := DebugInfo{
		ID:              rf.id,
		State:           rf.state.String(),
		Term:            rf.currentTerm,
		VotedFor:        rf.votedFor,
		LeaderID:        rf.leaderID,
		CommitIndex:     rf.commitIndex,
		LastApplied:     rf.lastApplied,
		SnapshotIndex:   rf.snapshot.Index,
		SnapshotTerm:    rf.snapshot.Term,
		FirstLogIndex:   rf.firstLogIndex(),
		LastLogIndex:    rf.lastLogIndex(),
		LogEntryCount:   len(rf.log),
		LeaderContactMs: -1,
	}
	if !rf.leaderContact.IsZero() {
		info.LeaderContactMs = time.Since(rf.leaderContact).Milliseconds()
	}
	if rf.state == Leader {
		info.LeaderContactMs = 0
		info.PeerProgress = map[uint64]DebugPeerProgress{
			rf.id: {NextIndex: rf.lastLogIndex() + 1, MatchIndex: rf.lastLogIndex(), Reachable: true},
		}
		for id, p := range rf.peers {
			info.PeerProgress[id] = DebugPeerProgress{
				NextIndex:     p.next,
				MatchIndex:    p.match,
				LastContactMs: time.Since(p.lastContact).Milliseconds(),
				Reachable:     !p.paused,
				Snapshotting:  p.snapshotting,
			}
		}
	}

	start := max(0, len(rf.log)-maxEntries)
	for _, e := range rf.log[start:] {
		info.RecentEntries = append(info.RecentEntries, DebugEntry{Index: e.Index, Term: e.Term, Data: e.Data})
	}
	return info
}

// --- Snapshots ---

// Snapshot stores the state machine's serialized state through index, which
// must have been delivered to it, and compacts the log below it except for the
// trailing entries.
func (rf *Raft) Snapshot(index uint64, data []byte) error {
	rf.snapMu.Lock()
	defer rf.snapMu.Unlock()

	rf.mu.Lock()
	term, ok := rf.termAt(index)
	stale := index <= rf.snapshot.Index
	rf.mu.Unlock()
	if stale {
		return nil
	}
	if delivered := rf.delivered.Load(); index > delivered || !ok {
		return fmt.Errorf("raft: cannot snapshot index %d, only %d were delivered", index, delivered)
	}

	// Writing the data can take a while. Heartbeats must keep flowing.
	meta := SnapshotMeta{Index: index, Term: term}
	if err := rf.storage.SaveSnapshot(meta, data); err != nil {
		return err
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()
	rf.snapshot = meta
	if rf.killed {
		return nil
	}
	if index > rf.trailing && index-rf.trailing > rf.baseIndex {
		base := index - rf.trailing
		rf.baseTerm, _ = rf.termAt(base)
		rf.log = rf.entriesFrom(base + 1)
		rf.baseIndex = base
		rf.persistMeta()
		rf.persistRewrite()
	}
	rf.emit(EventSnapshot, index, 0, fmt.Sprintf("%.1f MB, the log now starts at #%d", float64(len(data))/(1<<20), rf.firstLogIndex()))
	return nil
}

func (rf *Raft) ReadSnapshot() (SnapshotMeta, []byte, error) {
	rf.snapMu.Lock()
	defer rf.snapMu.Unlock()
	_, data, err := rf.storage.ReadSnapshot()
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.snapshot, data, err
}

// --- Elections ---

func (rf *Raft) resetElectionTimer() {
	spread := int64(electionTimeoutMax - electionTimeoutMin)
	rf.electionDeadline = time.Now().Add(electionTimeoutMin + time.Duration(rand.Int63n(spread)))
}

func (rf *Raft) ticker() {
	tick := time.NewTicker(tickInterval)
	defer tick.Stop()
	for {
		select {
		case <-rf.done:
			return
		case <-tick.C:
		}
		rf.mu.Lock()
		if !rf.killed {
			rf.tick()
		}
		rf.mu.Unlock()
	}
}

func (rf *Raft) tick() {
	now := time.Now()
	if rf.state != Leader {
		if now.After(rf.electionDeadline) {
			rf.startPreVote()
		}
		return
	}

	active := 1
	for _, p := range rf.peers {
		if p.snapshotting || now.Sub(p.lastContact) < quorumTimeout {
			active++
		}
	}
	if active*2 <= len(rf.ids) {
		rf.stepDown(rf.currentTerm, 0, "lost contact with a majority")
		return
	}

	heartbeat := now.Sub(rf.lastHeartbeat) >= heartbeatInterval
	if heartbeat {
		rf.lastHeartbeat = now
	}
	for _, p := range rf.peers {
		// Followers normally learn the commit index along with new entries.
		// Telling them right away would make those entries wait a round trip.
		if heartbeat || (!p.paused && p.sentCommit < rf.commitIndex) {
			p.heartbeatDue = true
			p.cond.Signal()
		}
	}
}

// startPreVote checks that a majority would elect this node before it bumps
// its term, so a node coming back from a partition can't depose a healthy
// leader (thesis §9.6).
func (rf *Raft) startPreVote() {
	if rf.state != PreCandidate {
		rf.emit(EventPreVote, 0, 0, "")
	}
	rf.state = PreCandidate
	rf.leaderID = 0
	rf.resetElectionTimer()
	rf.campaign(true)
}

func (rf *Raft) startElection() {
	rf.state = Candidate
	rf.currentTerm++
	rf.votedFor = rf.id
	rf.persistMeta()
	rf.resetElectionTimer()
	rf.emit(EventElection, 0, 0, "")
	rf.campaign(false)
}

func (rf *Raft) campaign(pre bool) {
	term, state := rf.currentTerm, rf.state
	args := &RequestVoteArgs{
		Term:         term,
		CandidateID:  rf.id,
		LastLogIndex: rf.lastLogIndex(),
		LastLogTerm:  rf.lastLogTerm(),
		PreVote:      pre,
	}
	if pre {
		args.Term = term + 1
	}

	votes := 0
	deadline := rf.electionDeadline
	count := func() {
		votes++
		if votes*2 <= len(rf.ids) {
			return
		}
		if pre {
			rf.startElection()
		} else {
			rf.becomeLeader()
		}
	}

	for id := range rf.peers {
		go func(peer uint64) {
			reply, err := rf.transport.RequestVote(peer, args)
			if err != nil || reply == nil {
				return
			}
			rf.mu.Lock()
			defer rf.mu.Unlock()
			if rf.killed {
				return
			}
			if reply.Term > rf.currentTerm && !reply.VoteGranted {
				rf.stepDown(reply.Term, 0, fmt.Sprintf("node %d is at term %d", peer, reply.Term))
				return
			}
			// The deadline identifies the round, since pre-votes share a term.
			if rf.state != state || rf.currentTerm != term || !rf.electionDeadline.Equal(deadline) {
				return
			}
			if reply.VoteGranted {
				if !pre {
					rf.emit(EventVoteReceived, 0, peer, "")
				}
				count()
			}
		}(id)
	}
	count()
}

// stepDown turns the node into a follower, adopting term if it is newer.
func (rf *Raft) stepDown(term, leader uint64, why string) {
	if term > rf.currentTerm {
		rf.currentTerm = term
		rf.votedFor = 0
		rf.leaderID = 0
		rf.persistMeta()
	}
	if rf.state == Leader {
		rf.emit(EventStepDown, 0, 0, why)
		if rf.onStepDown != nil {
			rf.onStepDown(rf.currentTerm)
		}
		rf.leaderID = 0
		rf.failReads()
		rf.resetElectionTimer()
	}
	rf.state = Follower
	rf.leading.Store(false)
	if leader != 0 && leader != rf.leaderID {
		rf.leaderID = leader
		rf.emit(EventFollowing, 0, leader, "")
	}
}

func (rf *Raft) becomeLeader() {
	rf.state = Leader
	rf.leading.Store(true)
	rf.leaderID = rf.id
	now := time.Now()
	for _, p := range rf.peers {
		*p = peerState{next: rf.lastLogIndex() + 1, lastContact: now, heartbeatDue: true, cond: p.cond}
	}
	rf.lastHeartbeat = now
	rf.emit(EventLeader, rf.lastLogIndex(), 0, "")

	// Only entries of the current term can be committed by counting replicas
	// (§5.4.2). The no-op gets everything before it committed right away.
	rf.appendLocal(nil)
}

// --- RPC handlers, called by the transport without the lock ---

func (rf *Raft) HandleRequestVote(args *RequestVoteArgs) *RequestVoteReply {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.killed {
		return &RequestVoteReply{}
	}

	upToDate := args.LastLogTerm > rf.lastLogTerm() ||
		(args.LastLogTerm == rf.lastLogTerm() && args.LastLogIndex >= rf.lastLogIndex())

	if args.PreVote {
		leaderAlive := rf.state == Leader || time.Since(rf.leaderContact) < electionTimeoutMin
		return &RequestVoteReply{
			Term:        rf.currentTerm,
			VoteGranted: args.Term > rf.currentTerm && upToDate && !leaderAlive,
		}
	}

	if args.Term > rf.currentTerm {
		rf.stepDown(args.Term, 0, fmt.Sprintf("node %d started an election", args.CandidateID))
	}
	grant := args.Term == rf.currentTerm && upToDate &&
		(rf.votedFor == 0 || rf.votedFor == args.CandidateID)
	if grant {
		if rf.votedFor != args.CandidateID {
			rf.votedFor = args.CandidateID
			rf.persistMeta()
		}
		rf.resetElectionTimer()
		rf.emit(EventVoteGranted, 0, args.CandidateID, "")
	}
	return &RequestVoteReply{Term: rf.currentTerm, VoteGranted: grant}
}

// acceptLeader is the common start of the leader-to-follower RPCs. It returns
// false if the sender is a deposed leader.
func (rf *Raft) acceptLeader(term, leader uint64) bool {
	if rf.killed || term < rf.currentTerm {
		return false
	}
	rf.stepDown(term, leader, "a newer leader took over")
	rf.leaderContact = time.Now()
	rf.resetElectionTimer()
	return true
}

func (rf *Raft) HandleAppendEntries(args *AppendEntriesArgs) *AppendEntriesReply {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if !rf.acceptLeader(args.Term, args.LeaderID) {
		return &AppendEntriesReply{Term: rf.currentTerm}
	}
	reply := &AppendEntriesReply{Term: rf.currentTerm}

	if args.PrevLogIndex > rf.lastLogIndex() {
		reply.ConflictIndex = rf.lastLogIndex() + 1
		return reply
	}
	// Below baseIndex everything is committed, so it can't conflict.
	if prevTerm, ok := rf.termAt(args.PrevLogIndex); ok && prevTerm != args.PrevLogTerm {
		reply.ConflictTerm = prevTerm
		reply.ConflictIndex = args.PrevLogIndex
		for reply.ConflictIndex > rf.firstLogIndex() {
			if t, _ := rf.termAt(reply.ConflictIndex - 1); t != prevTerm {
				break
			}
			reply.ConflictIndex--
		}
		return reply
	}

	for i, entry := range args.Entries {
		if entry.Index <= rf.baseIndex {
			continue
		}
		term, ok := rf.termAt(entry.Index)
		if ok && term == entry.Term {
			continue
		}
		fresh := args.Entries[i:]
		if !ok {
			rf.log = append(rf.log, fresh...)
			rf.persistAppend(fresh)
			break
		}
		if entry.Index <= rf.commitIndex {
			panic(fmt.Sprintf("raft: leader %d conflicts with committed entry %d", args.LeaderID, entry.Index))
		}
		rf.emit(EventTruncate, entry.Index, args.LeaderID,
			fmt.Sprintf("dropped %d uncommitted entries", rf.lastLogIndex()-entry.Index+1))
		rf.log = append(rf.log[:entry.Index-rf.firstLogIndex()], fresh...)
		rf.persistRewrite()
		break
	}

	// Only what this RPC covered is known to match the leader's log.
	verified := args.PrevLogIndex + uint64(len(args.Entries))
	if len(args.Entries) > 0 {
		rf.emit(EventAppended, verified, rf.id, "")
	}
	if commit := min(args.LeaderCommit, verified); commit > rf.commitIndex {
		rf.commitIndex = commit
		rf.applyCond.Signal()
		rf.emit(EventCommit, commit, 0, "")
	}
	reply.Success = true
	return reply
}

func (rf *Raft) HandleInstallSnapshot(args *InstallSnapshotArgs) *InstallSnapshotReply {
	rf.snapMu.Lock()
	defer rf.snapMu.Unlock()
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if !rf.acceptLeader(args.Term, args.LeaderID) {
		return &InstallSnapshotReply{Term: rf.currentTerm}
	}
	reply := &InstallSnapshotReply{Term: rf.currentTerm}
	if args.LastIncludedIndex <= rf.commitIndex {
		return reply
	}

	meta := SnapshotMeta{Index: args.LastIncludedIndex, Term: args.LastIncludedTerm}
	if err := rf.storage.SaveSnapshot(meta, args.Data); err != nil {
		panic("raft: save snapshot: " + err.Error())
	}

	if term, ok := rf.termAt(meta.Index); ok && term == meta.Term {
		rf.log = rf.entriesFrom(meta.Index + 1)
	} else {
		rf.log = nil
	}
	rf.snapshot = meta
	rf.baseIndex, rf.baseTerm = meta.Index, meta.Term
	rf.persistMeta()
	rf.persistRewrite()
	rf.commitIndex = meta.Index

	rf.pendingSnapshot = &ApplyMsg{
		SnapshotValid: true,
		Snapshot:      args.Data,
		SnapshotIndex: meta.Index,
		SnapshotTerm:  meta.Term,
	}
	rf.applyCond.Signal()
	rf.resetElectionTimer()
	rf.emit(EventSnapshotInstalled, meta.Index, args.LeaderID, fmt.Sprintf("%.1f MB", float64(len(args.Data))/(1<<20)))
	return reply
}

// --- Replication ---

func (rf *Raft) wakeReplicators() {
	for _, p := range rf.peers {
		p.cond.Signal()
	}
}

func (rf *Raft) needsSend(p *peerState) bool {
	if rf.state != Leader {
		return false
	}
	return p.heartbeatDue || (!p.paused && (p.next <= rf.lastLogIndex() || p.ackedRead < rf.readSeq))
}

func (rf *Raft) replicator(peer uint64) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	p := rf.peers[peer]
	for !rf.killed {
		if !rf.needsSend(p) {
			p.cond.Wait()
			continue
		}
		p.heartbeatDue = false
		if p.next < rf.firstLogIndex() {
			rf.sendSnapshot(peer, p)
		} else {
			rf.sendEntries(peer, p)
		}
	}
}

// exchange runs one RPC with the lock released and handles what every reply
// has in common. It returns true if this node still leads the term the request
// was sent in and the peer acknowledged that.
func (rf *Raft) exchange(peer uint64, p *peerState, call func() (uint64, error)) bool {
	term, seq := rf.currentTerm, rf.readSeq
	rf.mu.Unlock()
	replyTerm, err := call()
	rf.mu.Lock()

	if rf.killed || rf.state != Leader || rf.currentTerm != term {
		return false
	}
	if err != nil || replyTerm < term {
		if !p.paused {
			rf.emit(EventPeerDown, 0, peer, "")
		}
		p.paused = true
		return false
	}
	if replyTerm > term {
		rf.stepDown(replyTerm, 0, fmt.Sprintf("node %d is at term %d", peer, replyTerm))
		return false
	}
	if p.paused {
		rf.emit(EventPeerUp, 0, peer, "")
	}
	p.paused = false
	p.lastContact = time.Now()
	p.ackedRead = max(p.ackedRead, seq)
	rf.completeReads()
	return true
}

func (rf *Raft) sendEntries(peer uint64, p *peerState) {
	prevTerm, ok := rf.termAt(p.next - 1)
	if !ok {
		panic(fmt.Sprintf("raft: next index %d of node %d outside log [%d, %d]",
			p.next, peer, rf.firstLogIndex(), rf.lastLogIndex()))
	}
	args := &AppendEntriesArgs{
		Term:         rf.currentTerm,
		LeaderID:     rf.id,
		PrevLogIndex: p.next - 1,
		PrevLogTerm:  prevTerm,
		Entries:      rf.nextBatch(p.next),
		LeaderCommit: rf.commitIndex,
	}

	var reply *AppendEntriesReply
	acked := rf.exchange(peer, p, func() (uint64, error) {
		var err error
		if reply, err = rf.transport.AppendEntries(peer, args); err != nil {
			return 0, err
		}
		return reply.Term, nil
	})
	if !acked {
		return
	}

	if reply.Success {
		p.sentCommit = args.LeaderCommit
		if match := args.PrevLogIndex + uint64(len(args.Entries)); match > p.match {
			p.match = match
			p.next = match + 1
			rf.emit(EventAcked, match, peer, "")
			rf.maybeAdvanceCommit()
		}
		return
	}

	// Skip back a whole term at a time: to just after our last entry of the
	// conflicting term, or to where the follower's run of it begins.
	next := reply.ConflictIndex
	if reply.ConflictTerm != 0 {
		for i := len(rf.log) - 1; i >= 0 && rf.log[i].Term >= reply.ConflictTerm; i-- {
			if rf.log[i].Term == reply.ConflictTerm {
				next = rf.log[i].Index + 1
				break
			}
		}
	}
	p.next = max(1, min(next, args.PrevLogIndex))
}

func (rf *Raft) sendSnapshot(peer uint64, p *peerState) {
	p.snapshotting = true
	var meta SnapshotMeta
	acked := rf.exchange(peer, p, func() (uint64, error) {
		var data []byte
		var err error
		if meta, data, err = rf.ReadSnapshot(); err != nil {
			return 0, err
		}
		if len(data) == 0 {
			return 0, errors.New("raft: no snapshot to send")
		}
		rf.mu.Lock()
		args := &InstallSnapshotArgs{
			Term:              rf.currentTerm,
			LeaderID:          rf.id,
			LastIncludedIndex: meta.Index,
			LastIncludedTerm:  meta.Term,
			Data:              data,
		}
		leading := rf.state == Leader
		rf.mu.Unlock()
		if !leading {
			return 0, ErrNotLeader
		}
		reply, err := rf.transport.InstallSnapshot(peer, args)
		if err != nil {
			return 0, err
		}
		return reply.Term, nil
	})
	p.snapshotting = false
	if !acked {
		return
	}
	p.next = max(p.next, meta.Index+1)
	if meta.Index > p.match {
		p.match = meta.Index
		rf.emit(EventSnapshotSent, meta.Index, peer, "")
		rf.maybeAdvanceCommit()
	}
}

func (rf *Raft) maybeAdvanceCommit() {
	index := rf.majority(rf.lastLogIndex(), func(p *peerState) uint64 { return p.match })
	if index <= rf.commitIndex {
		return
	}
	if term, ok := rf.termAt(index); !ok || term != rf.currentTerm {
		return
	}
	rf.commitIndex = index
	rf.emit(EventCommit, index, 0, "")
	rf.applyCond.Signal()
	rf.completeReads()
}

// --- Apply loop ---

func (rf *Raft) deliver(msg ApplyMsg) bool {
	select {
	case rf.applyCh <- msg:
		rf.delivered.Store(max(msg.CommandIndex, msg.SnapshotIndex))
		return true
	case <-rf.done:
		return false
	}
}

func (rf *Raft) applier() {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	for !rf.killed {
		if msg := rf.pendingSnapshot; msg != nil {
			rf.pendingSnapshot = nil
			rf.mu.Unlock()
			ok := rf.deliver(*msg)
			rf.mu.Lock()
			if !ok {
				return
			}
			rf.lastApplied = max(rf.lastApplied, msg.SnapshotIndex)
			continue
		}
		if rf.lastApplied >= rf.commitIndex {
			rf.applyCond.Wait()
			continue
		}

		from := rf.lastApplied + 1 - rf.firstLogIndex()
		to := min(rf.commitIndex+1-rf.firstLogIndex(), from+maxApplyWindow)
		entries := append([]Entry(nil), rf.log[from:to]...)

		rf.mu.Unlock()
		ok := true
		for i := 0; ok && i < len(entries); i++ {
			ok = rf.deliver(ApplyMsg{
				CommandValid: true,
				Command:      entries[i].Data,
				CommandIndex: entries[i].Index,
				CommandTerm:  entries[i].Term,
			})
		}
		rf.mu.Lock()
		if !ok {
			return
		}
		rf.lastApplied = entries[len(entries)-1].Index
	}
}
