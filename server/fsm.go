package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/gob"
	"fmt"
	"os"
	"sync"

	"github.com/ashuthe1/LakeStore/engine"
)

// appliedKey holds the index of the last Raft entry applied to the engine. It
// is written in the same batch as the entry's effects, so the two can't
// diverge. Keys starting with \x00 are reserved and hidden from clients.
var appliedKey = []byte("\x00lakestore:applied_index")

const restoreBatchBytes = 4 << 20

// FSM is the replicated state machine on top of the storage engine. Apply and
// Restore are only called from the node's apply loop.
type FSM struct {
	dir  string
	opts *engine.Options

	// mu keeps db from being closed or replaced while someone uses it.
	mu sync.RWMutex
	db *engine.DB

	appliedMu sync.Mutex
	applied   uint64
	advanced  chan struct{} // closed and replaced whenever applied moves
}

func NewFSM(dir string, opts *engine.Options) (*FSM, error) {
	db, err := engine.Open(dir, opts)
	if err != nil {
		return nil, err
	}
	f := &FSM{dir: dir, opts: opts, db: db, advanced: make(chan struct{})}
	val, found, err := db.Get(appliedKey)
	if err != nil {
		db.Close()
		return nil, err
	}
	if found && len(val) == 8 {
		f.applied = binary.BigEndian.Uint64(val)
	}
	return f, nil
}

func (f *FSM) Close() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.db.Close()
}

func (f *FSM) LastApplied() uint64 {
	f.appliedMu.Lock()
	defer f.appliedMu.Unlock()
	return f.applied
}

func (f *FSM) setApplied(index uint64) {
	f.appliedMu.Lock()
	defer f.appliedMu.Unlock()
	f.applied = index
	close(f.advanced)
	f.advanced = make(chan struct{})
}

// WaitApplied blocks until everything through index is applied.
func (f *FSM) WaitApplied(ctx context.Context, index uint64) error {
	for {
		f.appliedMu.Lock()
		done, advanced := f.applied >= index, f.advanced
		f.appliedMu.Unlock()
		if done {
			return nil
		}
		select {
		case <-advanced:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func putApplied(batch *engine.WriteBatch, index uint64) {
	batch.Put(appliedKey, binary.BigEndian.AppendUint64(nil, index))
}

// Apply executes one committed entry. Raft re-delivers entries after a
// restart, so those already applied are skipped; a gap is an error.
func (f *FSM) Apply(index uint64, data []byte) error {
	applied := f.LastApplied()
	if index <= applied {
		return nil
	}
	if index != applied+1 {
		return fmt.Errorf("fsm: got entry %d right after %d", index, applied)
	}
	cmds, err := DecodeCommands(data)
	if err != nil {
		return fmt.Errorf("fsm: entry %d: %w", index, err)
	}

	batch := engine.NewWriteBatch()
	defer batch.Destroy()
	for _, cmd := range cmds {
		if cmd.Op == OpPut {
			batch.Put(cmd.Key, cmd.Value)
		} else {
			batch.Delete(cmd.Key)
		}
	}
	putApplied(batch, index)

	f.mu.RLock()
	defer f.mu.RUnlock()
	// No fsync: anything the engine loses in a crash is still in the Raft log.
	if err := f.db.Write(batch, false); err != nil {
		return fmt.Errorf("fsm: entry %d: %w", index, err)
	}
	f.setApplied(index)
	return nil
}

func (f *FSM) Get(key []byte) ([]byte, bool, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.db.Get(key)
}

// Scan returns pairs from startKey on until it has limit of them or about
// maxBytes of data. more tells whether it stopped short of the end.
func (f *FSM) Scan(startKey []byte, limit, maxBytes int) (pairs [][2][]byte, more bool, err error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	it, err := f.db.NewIterator()
	if err != nil {
		return nil, false, err
	}
	defer it.Close()

	if len(startKey) == 0 || startKey[0] == 0 {
		startKey = []byte{1}
	}
	size := 0
	for it.Seek(startKey); it.Valid(); it.Next() {
		if len(pairs) == limit || size >= maxBytes {
			return pairs, true, nil
		}
		k, v := it.Key(), it.Value()
		pairs = append(pairs, [2][]byte{k, v})
		size += len(k) + len(v)
	}
	return pairs, false, it.Err()
}

type snapshotPayload struct {
	AppliedIndex uint64
	Pairs        [][2][]byte
}

// FSMSnapshot is a frozen view of the state machine. Apply can go on while it
// is being encoded.
type FSMSnapshot struct {
	Index uint64
	fsm   *FSM
	it    *engine.Iterator
}

func (f *FSM) BeginSnapshot() (*FSMSnapshot, error) {
	f.mu.RLock()
	it, err := f.db.NewIterator()
	if err != nil {
		f.mu.RUnlock()
		return nil, err
	}
	return &FSMSnapshot{Index: f.LastApplied(), fsm: f, it: it}, nil
}

func (s *FSMSnapshot) Release() {
	s.it.Close()
	s.fsm.mu.RUnlock()
}

func (s *FSMSnapshot) Encode() ([]byte, error) {
	payload := snapshotPayload{AppliedIndex: s.Index}
	for s.it.SeekToFirst(); s.it.Valid(); s.it.Next() {
		k := s.it.Key()
		if !bytes.Equal(k, appliedKey) {
			payload.Pairs = append(payload.Pairs, [2][]byte{k, s.it.Value()})
		}
	}
	if err := s.it.Err(); err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(&payload); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// Restore replaces the engine's contents with a snapshot, unless they are
// newer. The applied marker goes in last: after a crash halfway through, the
// engine looks empty and NewNode restores it again.
func (f *FSM) Restore(data []byte) error {
	var payload snapshotPayload
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&payload); err != nil {
		return fmt.Errorf("fsm: decode snapshot: %w", err)
	}
	if payload.AppliedIndex <= f.LastApplied() {
		return nil
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	f.db.Close()
	if err := os.RemoveAll(f.dir); err != nil {
		return fmt.Errorf("fsm: wipe for restore: %w", err)
	}
	db, err := engine.Open(f.dir, f.opts)
	if err != nil {
		return fmt.Errorf("fsm: reopen for restore: %w", err)
	}
	f.db = db

	for i := 0; ; {
		batch := engine.NewWriteBatch()
		for size := 0; i < len(payload.Pairs) && size < restoreBatchBytes; i++ {
			kv := payload.Pairs[i]
			batch.Put(kv[0], kv[1])
			size += len(kv[0]) + len(kv[1])
		}
		last := i == len(payload.Pairs)
		if last {
			putApplied(batch, payload.AppliedIndex)
		}
		err := db.Write(batch, last)
		batch.Destroy()
		if err != nil {
			return fmt.Errorf("fsm: restore: %w", err)
		}
		if last {
			break
		}
	}
	f.setApplied(payload.AppliedIndex)
	return nil
}

// debug runs one of the engine's introspection calls.
func (f *FSM) debug(call func(*engine.DB) (string, error)) (string, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return call(f.db)
}

// DecodeSnapshotForDebug summarizes a snapshot for the inspector.
func DecodeSnapshotForDebug(data []byte, samplePairs int) (map[string]any, error) {
	var payload snapshotPayload
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&payload); err != nil {
		return nil, err
	}
	sample := make([]map[string]string, 0, samplePairs)
	for _, kv := range payload.Pairs[:min(samplePairs, len(payload.Pairs))] {
		v, _ := previewString(kv[1])
		sample = append(sample, map[string]string{"key": string(kv[0]), "value": v})
	}
	return map[string]any{
		"applied_index": payload.AppliedIndex,
		"pair_count":    len(payload.Pairs),
		"sample_pairs":  sample,
	}, nil
}
