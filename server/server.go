// Package server wires a LakeStore node together: the storage engine behind
// the replicated state machine, the Raft core, and the gRPC services.
package server

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"path/filepath"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ashuthe1/LakeStore/api/pb"
	"github.com/ashuthe1/LakeStore/client"
	"github.com/ashuthe1/LakeStore/engine"
	"github.com/ashuthe1/LakeStore/internal/rpc"
	"github.com/ashuthe1/LakeStore/raft"
)

const (
	proposalTimeout = 5 * time.Second
	readTimeout     = 5 * time.Second

	maxProposalBatch = 512
	maxProposalBytes = 1 << 20

	maxScanLimit = 10000
	maxScanBytes = 8 << 20

	maxKeySize   = 64 << 10
	maxValueSize = 16 << 20
)

// Config describes one node of a cluster.
type Config struct {
	ID         uint64
	ListenAddr string
	Peers      map[uint64]string // node ID -> address, including self
	DataDir    string

	// HTTPAddr serves a page and an API to read and write keys if set. There is
	// no authentication, so keep it on localhost.
	HTTPAddr string

	// DebugAddr serves the same plus the inspector if set, and turns on the tracking behind
	// it. Without it a node records nothing about what it does. Keep it on
	// localhost: it can write keys and inject network faults.
	DebugAddr string
	// DebugPeers maps node IDs to their inspectors. By default they are
	// assumed to be 1000 ports above the peer addresses.
	DebugPeers map[uint64]string

	// SnapshotThreshold is how many entries are applied between snapshots
	// (default 8192).
	SnapshotThreshold uint64

	EngineOptions *engine.Options
	Logger        *log.Logger
}

// Node is a running LakeStore server.
type Node struct {
	cfg       Config
	fsm       *FSM
	rf        *raft.Raft
	storage   *raft.FileStorage
	transport *grpcTransport
	faults    faults
	grpc      *grpc.Server
	listener  net.Listener
	logger    *log.Logger
	started   time.Time
	history   *history // nil unless the inspector is on

	web      *client.Client
	httpWeb  *webServer
	debugWeb *webServer

	// waitMu is held across raft.Start so that an entry can't be applied
	// before its waiters are registered.
	waitMu  sync.Mutex
	waiters map[uint64]*waiterGroup

	lastSnapshotAt uint64 // apply loop only
	snapshotBusy   chan struct{}
	snapshots      sync.WaitGroup

	proposeCh chan *proposal
	applyCh   chan raft.ApplyMsg
	applyDone chan struct{}
	closeOnce sync.Once
	stopCh    chan struct{}
	failed    chan error
}

type proposal struct {
	cmd   Command
	resp  chan error
	trace *opTrace
}

// waiterGroup is every proposal batched into one log entry.
type waiterGroup struct {
	term  uint64
	batch []*proposal
}

// NewNode recovers a node from its data directory and starts serving.
func NewNode(cfg Config) (_ *Node, err error) {
	if cfg.SnapshotThreshold == 0 {
		cfg.SnapshotThreshold = 8192
	}
	if cfg.Logger == nil {
		cfg.Logger = log.Default()
	}
	if cfg.DebugPeers == nil {
		cfg.DebugPeers = guessDebugPeers(cfg.Peers)
	}

	n := &Node{
		cfg:          cfg,
		logger:       cfg.Logger,
		started:      time.Now(),
		waiters:      make(map[uint64]*waiterGroup),
		snapshotBusy: make(chan struct{}, 1),
		proposeCh:    make(chan *proposal, 4096),
		applyCh:      make(chan raft.ApplyMsg, 256),
		applyDone:    make(chan struct{}),
		stopCh:       make(chan struct{}),
		failed:       make(chan error, 1),
	}

	engineOpts := engine.Options{}
	if cfg.EngineOptions != nil {
		engineOpts = *cfg.EngineOptions
	}
	raftOpts := []raft.Option{
		raft.WithTrailingLogs(cfg.SnapshotThreshold / 4),
		raft.WithStepDown(func(term uint64) {
			go n.failWaiters(func(_ uint64, wg *waiterGroup) bool { return wg.term <= term })
		}),
	}
	if cfg.DebugAddr != "" {
		n.history = &history{}
		engineOpts.Tracking = true
		raftOpts = append(raftOpts, raft.WithObserver(n.history.observe))
	}

	var cleanup []func()
	defer func() {
		if err != nil {
			for i := len(cleanup) - 1; i >= 0; i-- {
				cleanup[i]()
			}
			err = fmt.Errorf("node %d: %w", cfg.ID, err)
		}
	}()

	// Claim the port first, so a second copy of the node fails before it
	// touches any data.
	if n.listener, err = net.Listen("tcp", cfg.ListenAddr); err != nil {
		return nil, err
	}
	cleanup = append(cleanup, func() { n.listener.Close() })

	if n.fsm, err = NewFSM(filepath.Join(cfg.DataDir, "engine"), &engineOpts); err != nil {
		return nil, fmt.Errorf("open engine: %w", err)
	}
	cleanup = append(cleanup, n.fsm.Close)

	if n.storage, err = raft.NewFileStorage(filepath.Join(cfg.DataDir, "raft")); err != nil {
		return nil, err
	}
	cleanup = append(cleanup, func() { n.storage.Close() })

	if err = n.restoreFromDisk(); err != nil {
		return nil, err
	}

	ids := make([]uint64, 0, len(cfg.Peers))
	for id := range cfg.Peers {
		ids = append(ids, id)
	}
	n.transport = newGRPCTransport(cfg.Peers, &n.faults)
	cleanup = append(cleanup, n.transport.Close)

	n.rf, err = raft.New(cfg.ID, ids, n.transport, n.storage, n.applyCh, raftOpts...)
	if err != nil {
		return nil, err
	}
	cleanup = append(cleanup, n.rf.Kill)
	if base, applied := n.rf.BaseIndex(), n.fsm.LastApplied(); applied < base {
		return nil, fmt.Errorf("engine is at entry %d but the log only starts after %d, and there is no snapshot to bridge the gap", applied, base)
	}
	n.lastSnapshotAt = n.rf.Debug(0).SnapshotIndex

	n.web = newWebClient(cfg.Peers)
	cleanup = append(cleanup, n.web.Close)
	if cfg.HTTPAddr != "" {
		if n.httpWeb, err = n.startWeb(cfg.HTTPAddr, false); err != nil {
			return nil, err
		}
		cleanup = append(cleanup, n.httpWeb.stop)
		n.logger.Printf("data page on http://%s/data", n.HTTPAddr())
	}
	if cfg.DebugAddr != "" {
		if n.debugWeb, err = n.startWeb(cfg.DebugAddr, true); err != nil {
			return nil, err
		}
		n.logger.Printf("inspector on http://%s", n.DebugAddr())
	}

	n.grpc = grpc.NewServer(
		grpc.MaxRecvMsgSize(rpc.MaxMessageSize), grpc.MaxSendMsgSize(rpc.MaxMessageSize))
	pb.RegisterRaftTransportServer(n.grpc, &raftService{rf: n.rf, faults: &n.faults})
	pb.RegisterKVServer(n.grpc, &kvService{node: n})

	go n.applyLoop()
	go n.proposer()
	go func() {
		if err := n.grpc.Serve(n.listener); err != nil {
			n.logger.Printf("grpc serve: %v", err)
		}
	}()
	n.logger.Printf("serving on %s", cfg.ListenAddr)
	return n, nil
}

// restoreFromDisk brings an engine that is behind the stored snapshot up to
// it: the entries in between are no longer in the log.
func (n *Node) restoreFromDisk() error {
	meta, data, err := n.storage.ReadSnapshot()
	if err != nil {
		return err
	}
	before := n.fsm.LastApplied()
	if len(data) == 0 || (meta.Index != 0 && meta.Index <= before) {
		return nil
	}
	if err := n.fsm.Restore(data); err != nil {
		return err
	}
	if now := n.fsm.LastApplied(); now != before {
		n.logger.Printf("engine was at entry %d, restored it from the snapshot at %d", before, now)
		n.history.record("restore", now, "engine was behind the snapshot")
	}
	return nil
}

func (n *Node) Close() {
	n.closeOnce.Do(func() {
		close(n.stopCh)
		n.httpWeb.stop()
		n.debugWeb.stop()
		n.web.Close()
		n.grpc.Stop()
		n.rf.Kill()
		<-n.applyDone
		n.snapshots.Wait()
		n.transport.Close()
		n.storage.Close()
		n.fsm.Close()
	})
}

// Failed yields an error if the node had to stop because it could no longer
// apply committed entries. The process should exit.
func (n *Node) Failed() <-chan error { return n.failed }

func (n *Node) Addr() string { return n.listener.Addr().String() }

func (n *Node) IsLeader() bool { return n.rf.IsLeader() }

// --- Apply loop ---

func (n *Node) applyLoop() {
	defer close(n.applyDone)
	for {
		var msg raft.ApplyMsg
		select {
		case msg = <-n.applyCh:
		case <-n.stopCh:
			return
		}

		var err error
		if msg.SnapshotValid {
			if err = n.fsm.Restore(msg.Snapshot); err == nil {
				n.lastSnapshotAt = max(n.lastSnapshotAt, msg.SnapshotIndex)
				n.failWaiters(func(index uint64, _ *waiterGroup) bool { return index <= msg.SnapshotIndex })
			}
		} else if err = n.fsm.Apply(msg.CommandIndex, msg.Command); err == nil {
			n.history.progressed(eventApplied, msg.CommandIndex)
			n.notifyWaiters(msg.CommandIndex, msg.CommandTerm)
			n.maybeSnapshot(msg.CommandIndex)
		}
		if err != nil {
			// Skipping an entry would silently diverge from the other nodes.
			n.logger.Printf("FATAL: %v", err)
			n.history.record("failed", msg.CommandIndex, err.Error())
			n.rf.Kill()
			n.failed <- err
			return
		}
	}
}

func (n *Node) notifyWaiters(index, term uint64) {
	n.waitMu.Lock()
	wg := n.waiters[index]
	delete(n.waiters, index)
	n.waitMu.Unlock()
	if wg == nil {
		return
	}
	var err error
	if term != wg.term {
		err = errNotLeader // another leader's entry took the slot
	}
	for _, p := range wg.batch {
		p.resp <- err
	}
}

// failWaiters gives up on proposals whose outcome this node can't know.
func (n *Node) failWaiters(match func(index uint64, wg *waiterGroup) bool) {
	n.waitMu.Lock()
	defer n.waitMu.Unlock()
	for index, wg := range n.waiters {
		if match(index, wg) {
			delete(n.waiters, index)
			for _, p := range wg.batch {
				p.resp <- errLeadershipLost
			}
		}
	}
}

func (n *Node) maybeSnapshot(applied uint64) {
	if applied < n.lastSnapshotAt+n.cfg.SnapshotThreshold {
		return
	}
	select {
	case n.snapshotBusy <- struct{}{}:
	default:
		return
	}
	n.lastSnapshotAt = applied
	snap, err := n.fsm.BeginSnapshot()
	if err != nil {
		<-n.snapshotBusy
		n.logger.Printf("snapshot: %v", err)
		return
	}

	n.snapshots.Add(1)
	go func() {
		defer n.snapshots.Done()
		defer func() { <-n.snapshotBusy }()
		data, err := snap.Encode()
		snap.Release()
		if err == nil {
			err = n.rf.Snapshot(snap.Index, data)
		}
		if err != nil {
			n.logger.Printf("snapshot at entry %d: %v", snap.Index, err)
			return
		}
		n.logger.Printf("snapshot at entry %d (%d KB)", snap.Index, len(data)/1024)
	}()
}

// --- Proposals ---

var (
	errNotLeader      = errors.New("not the leader")
	errLeadershipLost = errors.New("lost leadership before the write was confirmed; it may or may not have happened")
	errQueueFull      = errors.New("too many writes in flight")
	errTimedOut       = errors.New("write timed out (no quorum?); it may still happen")
	errShuttingDown   = errors.New("node shutting down")
)

type invalidError string

func (e invalidError) Error() string { return string(e) }

func validateKey(key []byte) error {
	switch {
	case len(key) == 0:
		return invalidError("empty key")
	case key[0] == 0:
		return invalidError("keys must not start with a zero byte (reserved)")
	case len(key) > maxKeySize:
		return invalidError(fmt.Sprintf("key is %d bytes, the limit is %d", len(key), maxKeySize))
	}
	return nil
}

// propose replicates one command and waits until it is applied here.
func (n *Node) propose(cmd Command) error { return n.proposeTraced(cmd, nil) }

func (n *Node) proposeTraced(cmd Command, trace *opTrace) error {
	if err := validateKey(cmd.Key); err != nil {
		return err
	}
	if len(cmd.Value) > maxValueSize {
		return invalidError(fmt.Sprintf("value is %d bytes, the limit is %d", len(cmd.Value), maxValueSize))
	}
	if !n.IsLeader() {
		return errNotLeader
	}

	p := &proposal{cmd: cmd, resp: make(chan error, 1), trace: trace}
	select {
	case n.proposeCh <- p:
	default:
		return errQueueFull
	}
	timeout := time.NewTimer(proposalTimeout)
	defer timeout.Stop()
	select {
	case err := <-p.resp:
		return err
	case <-timeout.C:
		return errTimedOut
	case <-n.stopCh:
		return errShuttingDown
	}
}

// proposer packs whatever is queued into one Raft entry, so that one fsync and
// one replication round cover many writes.
func (n *Node) proposer() {
	var next *proposal
	for {
		if next == nil {
			select {
			case next = <-n.proposeCh:
			case <-n.stopCh:
				return
			}
		}
		batch := []*proposal{next}
		cmds := []Command{next.cmd}
		size := len(next.cmd.Key) + len(next.cmd.Value)
		next = nil

	fill:
		for len(batch) < maxProposalBatch {
			select {
			case p := <-n.proposeCh:
				size += len(p.cmd.Key) + len(p.cmd.Value)
				if size > maxProposalBytes {
					next = p
					break fill
				}
				batch = append(batch, p)
				cmds = append(cmds, p.cmd)
			default:
				break fill
			}
		}
		n.submit(batch, EncodeCommands(cmds))
	}
}

func (n *Node) submit(batch []*proposal, data []byte) {
	picked := time.Now()
	n.waitMu.Lock()
	index, term, isLeader := n.rf.Start(data)
	if isLeader {
		n.waiters[index] = &waiterGroup{term: term, batch: batch}
		for _, p := range batch {
			p.trace.markPlaced(picked, index, term, len(batch))
		}
	}
	n.waitMu.Unlock()

	if !isLeader {
		for _, p := range batch {
			p.resp <- errNotLeader
		}
	}
}

// readBarrier returns once a local read is linearizable: this node was
// confirmed as the leader after the call began, and has applied everything
// committed by then.
func (n *Node) readBarrier(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	index, err := n.rf.ReadIndex(ctx)
	if errors.Is(err, raft.ErrNotLeader) {
		return errNotLeader
	}
	if err != nil {
		return fmt.Errorf("could not confirm leadership: %w", err)
	}
	return n.fsm.WaitApplied(ctx, index)
}

// --- KV service ---

type kvService struct {
	pb.UnimplementedKVServer
	node *Node
}

func (s *kvService) toStatus(err error) error {
	var invalid invalidError
	switch {
	case err == nil:
		return nil
	case errors.As(err, &invalid):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, errNotLeader):
		id := s.node.rf.LeaderID()
		return status.Errorf(codes.FailedPrecondition,
			"not the leader; leader_id=%d leader_addr=%s", id, s.node.cfg.Peers[id])
	default:
		return status.Error(codes.Unavailable, err.Error())
	}
}

func (s *kvService) Put(ctx context.Context, req *pb.PutRequest) (*pb.PutResponse, error) {
	err := s.node.propose(Command{Op: OpPut, Key: req.Key, Value: req.Value})
	if err != nil {
		return nil, s.toStatus(err)
	}
	return &pb.PutResponse{}, nil
}

func (s *kvService) Delete(ctx context.Context, req *pb.DeleteRequest) (*pb.DeleteResponse, error) {
	if err := s.node.propose(Command{Op: OpDelete, Key: req.Key}); err != nil {
		return nil, s.toStatus(err)
	}
	return &pb.DeleteResponse{}, nil
}

func (s *kvService) Get(ctx context.Context, req *pb.GetRequest) (*pb.GetResponse, error) {
	if err := validateKey(req.Key); err != nil {
		return nil, s.toStatus(err)
	}
	if !req.AllowStale {
		if err := s.node.readBarrier(ctx); err != nil {
			return nil, s.toStatus(err)
		}
	}
	val, found, err := s.node.fsm.Get(req.Key)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &pb.GetResponse{Found: found, Value: val}, nil
}

func (s *kvService) Scan(ctx context.Context, req *pb.ScanRequest) (*pb.ScanResponse, error) {
	if err := s.node.readBarrier(ctx); err != nil {
		return nil, s.toStatus(err)
	}
	limit := maxScanLimit
	if req.Limit > 0 && req.Limit < maxScanLimit {
		limit = int(req.Limit)
	}
	pairs, more, err := s.node.fsm.Scan(req.StartKey, limit, maxScanBytes)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	resp := &pb.ScanResponse{More: more && len(pairs) != int(req.Limit)}
	for _, kv := range pairs {
		resp.Pairs = append(resp.Pairs, &pb.KeyValue{Key: kv[0], Value: kv[1]})
	}
	return resp, nil
}

func (s *kvService) Status(ctx context.Context, req *pb.StatusRequest) (*pb.StatusResponse, error) {
	info := s.node.rf.Debug(0)
	return &pb.StatusResponse{
		NodeId:      s.node.cfg.ID,
		State:       info.State,
		Term:        info.Term,
		LeaderId:    info.LeaderID,
		LeaderAddr:  s.node.cfg.Peers[info.LeaderID],
		CommitIndex: info.CommitIndex,
		LastApplied: s.node.fsm.LastApplied(),
	}, nil
}
