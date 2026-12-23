package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ashuthe1/LakeStore/api/pb"
	"github.com/ashuthe1/LakeStore/internal/rpc"
	"github.com/ashuthe1/LakeStore/raft"
)

const (
	voteTimeout       = 500 * time.Millisecond
	appendTimeout     = time.Second
	snapshotTimeout   = 2 * time.Minute
	snapshotChunkSize = 1 << 20
)

// faults simulates network trouble for this node's Raft traffic, in both
// directions. Only the inspector and tests set it.
type faults struct {
	isolated atomic.Bool
	delay    atomic.Int64
}

var errIsolated = errors.New("node is isolated (injected fault)")

func (f *faults) pass() error {
	if f.isolated.Load() {
		return errIsolated
	}
	if d := time.Duration(f.delay.Load()); d > 0 {
		time.Sleep(d)
	}
	return nil
}

// grpcTransport implements raft.Transport with one lazily dialed connection
// per peer.
type grpcTransport struct {
	faults *faults
	mu     sync.Mutex
	addrs  map[uint64]string
	conns  map[uint64]*grpc.ClientConn
	closed bool
}

func newGRPCTransport(addrs map[uint64]string, f *faults) *grpcTransport {
	return &grpcTransport{faults: f, addrs: addrs, conns: make(map[uint64]*grpc.ClientConn)}
}

func (t *grpcTransport) client(peer uint64) (pb.RaftTransportClient, error) {
	if err := t.faults.pass(); err != nil {
		return nil, err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return nil, errors.New("transport closed")
	}
	if conn, ok := t.conns[peer]; ok {
		return pb.NewRaftTransportClient(conn), nil
	}
	addr, ok := t.addrs[peer]
	if !ok {
		return nil, fmt.Errorf("unknown peer %d", peer)
	}
	conn, err := rpc.Dial(addr)
	if err != nil {
		return nil, err
	}
	t.conns[peer] = conn
	return pb.NewRaftTransportClient(conn), nil
}

func (t *grpcTransport) Close() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.closed = true
	for _, conn := range t.conns {
		conn.Close()
	}
}

func (t *grpcTransport) RequestVote(peer uint64, args *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	c, err := t.client(peer)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), voteTimeout)
	defer cancel()
	resp, err := c.RequestVote(ctx, &pb.RequestVoteArgs{
		Term:         args.Term,
		CandidateId:  args.CandidateID,
		LastLogIndex: args.LastLogIndex,
		LastLogTerm:  args.LastLogTerm,
		PreVote:      args.PreVote,
	})
	if err != nil {
		return nil, err
	}
	return &raft.RequestVoteReply{Term: resp.Term, VoteGranted: resp.VoteGranted}, nil
}

func (t *grpcTransport) AppendEntries(peer uint64, args *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	c, err := t.client(peer)
	if err != nil {
		return nil, err
	}
	entries := make([]*pb.Entry, len(args.Entries))
	for i, e := range args.Entries {
		entries[i] = &pb.Entry{Index: e.Index, Term: e.Term, Data: e.Data}
	}
	ctx, cancel := context.WithTimeout(context.Background(), appendTimeout)
	defer cancel()
	resp, err := c.AppendEntries(ctx, &pb.AppendEntriesArgs{
		Term:         args.Term,
		LeaderId:     args.LeaderID,
		PrevLogIndex: args.PrevLogIndex,
		PrevLogTerm:  args.PrevLogTerm,
		Entries:      entries,
		LeaderCommit: args.LeaderCommit,
	})
	if err != nil {
		return nil, err
	}
	return &raft.AppendEntriesReply{
		Term:          resp.Term,
		Success:       resp.Success,
		ConflictTerm:  resp.ConflictTerm,
		ConflictIndex: resp.ConflictIndex,
	}, nil
}

func (t *grpcTransport) InstallSnapshot(peer uint64, args *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	c, err := t.client(peer)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), snapshotTimeout)
	defer cancel()
	stream, err := c.InstallSnapshot(ctx)
	if err != nil {
		return nil, err
	}

	msg := &pb.InstallSnapshotArgs{
		Term:              args.Term,
		LeaderId:          args.LeaderID,
		LastIncludedIndex: args.LastIncludedIndex,
		LastIncludedTerm:  args.LastIncludedTerm,
	}
	for rest := args.Data; ; {
		n := min(len(rest), snapshotChunkSize)
		msg.Data, rest = rest[:n], rest[n:]
		// On EOF the peer ended the stream early; CloseAndRecv has the reason.
		if err := stream.Send(msg); err != nil && err != io.EOF {
			return nil, err
		} else if err == io.EOF || len(rest) == 0 {
			break
		}
		msg = &pb.InstallSnapshotArgs{}
	}
	resp, err := stream.CloseAndRecv()
	if err != nil {
		return nil, err
	}
	return &raft.InstallSnapshotReply{Term: resp.Term}, nil
}

// raftService is the receiving side of the transport.
type raftService struct {
	pb.UnimplementedRaftTransportServer
	rf     *raft.Raft
	faults *faults
}

func (s *raftService) admit() error {
	if s.faults.isolated.Load() {
		return status.Error(codes.Unavailable, errIsolated.Error())
	}
	return nil
}

func (s *raftService) RequestVote(ctx context.Context, args *pb.RequestVoteArgs) (*pb.RequestVoteReply, error) {
	if err := s.admit(); err != nil {
		return nil, err
	}
	reply := s.rf.HandleRequestVote(&raft.RequestVoteArgs{
		Term:         args.Term,
		CandidateID:  args.CandidateId,
		LastLogIndex: args.LastLogIndex,
		LastLogTerm:  args.LastLogTerm,
		PreVote:      args.PreVote,
	})
	return &pb.RequestVoteReply{Term: reply.Term, VoteGranted: reply.VoteGranted}, nil
}

func (s *raftService) AppendEntries(ctx context.Context, args *pb.AppendEntriesArgs) (*pb.AppendEntriesReply, error) {
	if err := s.admit(); err != nil {
		return nil, err
	}
	entries := make([]raft.Entry, len(args.Entries))
	for i, e := range args.Entries {
		entries[i] = raft.Entry{Index: e.Index, Term: e.Term, Data: e.Data}
	}
	reply := s.rf.HandleAppendEntries(&raft.AppendEntriesArgs{
		Term:         args.Term,
		LeaderID:     args.LeaderId,
		PrevLogIndex: args.PrevLogIndex,
		PrevLogTerm:  args.PrevLogTerm,
		Entries:      entries,
		LeaderCommit: args.LeaderCommit,
	})
	return &pb.AppendEntriesReply{
		Term:          reply.Term,
		Success:       reply.Success,
		ConflictTerm:  reply.ConflictTerm,
		ConflictIndex: reply.ConflictIndex,
	}, nil
}

func (s *raftService) InstallSnapshot(stream grpc.ClientStreamingServer[pb.InstallSnapshotArgs, pb.InstallSnapshotReply]) error {
	var args *raft.InstallSnapshotArgs
	for {
		if err := s.admit(); err != nil {
			return err
		}
		msg, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		if args == nil {
			args = &raft.InstallSnapshotArgs{
				Term:              msg.Term,
				LeaderID:          msg.LeaderId,
				LastIncludedIndex: msg.LastIncludedIndex,
				LastIncludedTerm:  msg.LastIncludedTerm,
			}
		}
		args.Data = append(args.Data, msg.Data...)
	}
	if args == nil {
		return status.Error(codes.InvalidArgument, "empty snapshot stream")
	}
	return stream.SendAndClose(&pb.InstallSnapshotReply{Term: s.rf.HandleInstallSnapshot(args).Term})
}
