package raft

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

type silentTransport struct{}

func (silentTransport) RequestVote(uint64, *RequestVoteArgs) (*RequestVoteReply, error) {
	return nil, errUnreachable
}
func (silentTransport) AppendEntries(uint64, *AppendEntriesArgs) (*AppendEntriesReply, error) {
	return nil, errUnreachable
}
func (silentTransport) InstallSnapshot(uint64, *InstallSnapshotArgs) (*InstallSnapshotReply, error) {
	return nil, errUnreachable
}

func waitDelivered(t *testing.T, rf *Raft, index uint64) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); rf.delivered.Load() < index; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("delivered %d of %d", rf.delivered.Load(), index)
		}
	}
}

func TestAppendAfterTornTailIsNotLost(t *testing.T) {
	dir := t.TempDir()
	fs, err := NewFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := fs.AppendLog([]Entry{{Index: 1, Term: 1, Data: []byte("a")}}); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(filepath.Join(dir, "log.bin"), os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		t.Fatal(err)
	}
	f.Write([]byte{40, 0, 0, 0, 1, 2, 3, 4, 5, 6})
	f.Close()

	fs, err = NewFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, entries, err := fs.Load(); err != nil || len(entries) != 1 {
		t.Fatalf("load: %d entries, err %v", len(entries), err)
	}
	if err := fs.AppendLog([]Entry{{Index: 2, Term: 1, Data: []byte("b")}}); err != nil {
		t.Fatal(err)
	}

	fs, _ = NewFileStorage(dir)
	_, entries, err := fs.Load()
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 {
		t.Fatalf("acknowledged entry lost after a torn tail: have %d entries, want 2", len(entries))
	}
}

func TestSnapshotIsDeliveredBeforeLaterEntries(t *testing.T) {
	for i := 0; i < 200; i++ {
		ch := make(chan ApplyMsg)
		rf, err := New(1, []uint64{1, 2, 3}, silentTransport{}, NewMemoryStorage(), ch)
		if err != nil {
			t.Fatal(err)
		}
		rf.HandleInstallSnapshot(&InstallSnapshotArgs{
			Term: 1, LeaderID: 2, LastIncludedIndex: 10, LastIncludedTerm: 1, Data: []byte("s")})
		rf.HandleAppendEntries(&AppendEntriesArgs{
			Term: 1, LeaderID: 2, PrevLogIndex: 10, PrevLogTerm: 1,
			Entries: []Entry{{Index: 11, Term: 1, Data: []byte("x")}}, LeaderCommit: 11})
		first := <-ch
		<-ch
		rf.Kill()
		if !first.SnapshotValid {
			t.Fatalf("round %d: entry %d delivered before the snapshot it builds on", i, first.CommandIndex)
		}
	}
}

func TestCommitNeverPassesVerifiedPrefix(t *testing.T) {
	st := NewMemoryStorage()
	st.SaveMeta(Meta{Term: 2})
	st.AppendLog([]Entry{{Index: 1, Term: 1}, {Index: 2, Term: 2, Data: []byte("stale")}, {Index: 3, Term: 2, Data: []byte("stale")}})
	rf, err := New(1, []uint64{1, 2, 3}, silentTransport{}, st, make(chan ApplyMsg, 10))
	if err != nil {
		t.Fatal(err)
	}
	defer rf.Kill()
	rf.HandleAppendEntries(&AppendEntriesArgs{Term: 3, LeaderID: 2, PrevLogIndex: 1, PrevLogTerm: 1, LeaderCommit: 3})
	if c := rf.CommitIndex(); c > 1 {
		t.Fatalf("committed through %d, but only index 1 was verified against the leader", c)
	}
}

func TestRejoiningNodeDoesNotDisruptLeader(t *testing.T) {
	c := newCluster(t, 3, false)
	defer c.shutdown()
	leader := c.checkOneLeader()
	term, _ := c.nodes[leader].GetState()

	follower := leader%3 + 1
	c.disconnect(follower)
	time.Sleep(4 * electionTimeoutMax)
	c.connect(follower)
	time.Sleep(2 * electionTimeoutMax)

	if now, isLeader := c.nodes[leader].GetState(); !isLeader || now != term {
		t.Fatalf("healthy leader was disrupted: term %d -> %d, still leader: %v", term, now, isLeader)
	}
}

func TestIsolatedLeaderStepsDown(t *testing.T) {
	c := newCluster(t, 3, false)
	defer c.shutdown()
	leader := c.checkOneLeader()
	c.disconnect(leader)
	time.Sleep(4 * electionTimeoutMax)
	if _, isLeader := c.nodes[leader].GetState(); isLeader {
		t.Fatal("leader cut off from the majority still claims leadership")
	}
}

func TestSnapshotDuringBacklogDelivery(t *testing.T) {
	st := NewMemoryStorage()
	st.SaveMeta(Meta{Term: 1})
	var entries []Entry
	for i := uint64(1); i <= 100; i++ {
		entries = append(entries, Entry{Index: i, Term: 1, Data: []byte(fmt.Sprint(i))})
	}
	st.AppendLog(entries)
	ch := make(chan ApplyMsg)
	rf, err := New(1, []uint64{1, 2, 3}, silentTransport{}, st, ch)
	if err != nil {
		t.Fatal(err)
	}
	defer rf.Kill()
	rf.HandleAppendEntries(&AppendEntriesArgs{Term: 1, LeaderID: 2, PrevLogIndex: 100, PrevLogTerm: 1, LeaderCommit: 100})
	for i := 1; i <= 50; i++ {
		<-ch
	}
	waitDelivered(t, rf, 50)
	if err := rf.Snapshot(50, []byte("s")); err != nil {
		t.Fatalf("snapshot of an entry the state machine already applied was refused: %v", err)
	}
	for i := 51; i <= 100; i++ {
		if m := <-ch; m.CommandIndex != uint64(i) {
			t.Fatalf("got index %d, want %d", m.CommandIndex, i)
		}
	}
}

func TestReadIndexNeedsLiveMajority(t *testing.T) {
	c := newCluster(t, 3, false)
	defer c.shutdown()
	idx := c.one("a", 3, true)
	leader := c.checkOneLeader()
	c.mu.Lock()
	rf := c.nodes[leader]
	c.mu.Unlock()

	got, err := rf.ReadIndex(context.Background())
	if err != nil || got < idx {
		t.Fatalf("healthy leader: index %d (want >= %d), err %v", got, idx, err)
	}

	c.disconnect(leader)
	ctx, cancel := context.WithTimeout(context.Background(), 4*electionTimeoutMax)
	defer cancel()
	if _, err := rf.ReadIndex(ctx); err == nil {
		t.Fatal("isolated leader confirmed a read")
	}

	c.connect(leader)
	for id := uint64(1); id <= 3; id++ {
		c.mu.Lock()
		n := c.nodes[id]
		c.mu.Unlock()
		if _, isLeader := n.GetState(); !isLeader {
			if _, err := n.ReadIndex(context.Background()); !errors.Is(err, ErrNotLeader) {
				t.Fatalf("follower %d answered a read index: %v", id, err)
			}
		}
	}
}

func TestLargeBacklogIsSentInBoundedBatches(t *testing.T) {
	c := newCluster(t, 3, false)
	defer c.shutdown()
	leader := c.checkOneLeader()
	follower := leader%3 + 1
	c.disconnect(follower)

	c.mu.Lock()
	rf := c.nodes[leader]
	c.mu.Unlock()
	payload := make([]byte, 64<<10)
	var last uint64
	for i := 0; i < 100; i++ {
		last, _, _ = rf.Start(payload)
	}
	rf.mu.Lock()
	batch := rf.nextBatch(rf.firstLogIndex())
	rf.mu.Unlock()
	size := 0
	for _, e := range batch {
		size += len(e.Data)
	}
	if size > maxAppendBytes || len(batch) == 0 {
		t.Fatalf("batch of %d entries, %d bytes", len(batch), size)
	}

	c.connect(follower)
	c.mu.Lock()
	lagging := c.nodes[follower]
	c.mu.Unlock()
	for deadline := time.Now().Add(10 * time.Second); lagging.CommitIndex() < last; {
		if time.Now().After(deadline) {
			t.Fatalf("follower stuck at %d of %d", lagging.CommitIndex(), last)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestTrailingLogsAvoidSnapshotForSmallLag(t *testing.T) {
	st := NewMemoryStorage()
	rf, err := New(1, []uint64{1}, silentTransport{}, st, make(chan ApplyMsg, 1000), WithTrailingLogs(20))
	if err != nil {
		t.Fatal(err)
	}
	defer rf.Kill()
	for deadline := time.Now().Add(5 * time.Second); rf.State() != Leader; {
		if time.Now().After(deadline) {
			t.Fatal("no leader")
		}
		time.Sleep(10 * time.Millisecond)
	}
	var last uint64
	for i := 0; i < 100; i++ {
		last, _, _ = rf.Start([]byte("x"))
	}
	if err := rf.Snapshot(last+1, []byte("state")); err == nil {
		t.Fatal("snapshot of an entry that doesn't exist was accepted")
	}
	waitDelivered(t, rf, last)
	if err := rf.Snapshot(last, []byte("state")); err != nil {
		t.Fatal(err)
	}
	if rf.BaseIndex() != last-20 {
		t.Fatalf("log compacted through %d, want %d", rf.BaseIndex(), last-20)
	}
	if info := rf.Debug(0); info.SnapshotIndex != last || info.LogEntryCount != 20 {
		t.Fatalf("snapshot %d, %d entries kept", info.SnapshotIndex, info.LogEntryCount)
	}
}

func TestConflictingLogIsDroppedAfterCrashMidInstall(t *testing.T) {
	st := NewMemoryStorage()
	st.AppendLog([]Entry{{Index: 1, Term: 1}, {Index: 2, Term: 1}, {Index: 3, Term: 1}})
	st.SaveSnapshot(SnapshotMeta{Index: 2, Term: 5}, []byte("s"))
	st.SaveMeta(Meta{Term: 5, SnapshotIndex: 2, SnapshotTerm: 5})
	rf, err := New(1, []uint64{1, 2, 3}, silentTransport{}, st, make(chan ApplyMsg, 10))
	if err != nil {
		t.Fatal(err)
	}
	defer rf.Kill()
	if info := rf.Debug(10); info.LastLogIndex != 2 {
		t.Fatalf("kept entries that conflict with the snapshot: last index %d", info.LastLogIndex)
	}
	if _, entries, _ := st.Load(); len(entries) != 0 {
		t.Fatalf("%d stale entries still on disk", len(entries))
	}
}
