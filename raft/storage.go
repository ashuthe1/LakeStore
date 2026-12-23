package raft

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sync"
	"syscall"
)

// Meta is the small, frequently rewritten part of a node's durable state.
// SnapshotIndex/SnapshotTerm describe the last entry compacted out of the log.
type Meta struct {
	Term          uint64
	VotedFor      uint64
	SnapshotIndex uint64
	SnapshotTerm  uint64
}

// SnapshotMeta identifies the last entry a snapshot includes.
type SnapshotMeta struct {
	Index uint64
	Term  uint64
}

// Storage persists a node's Raft state. Every mutating call must be durable
// before it returns: Raft promises things to other nodes based on it.
type Storage interface {
	SaveMeta(meta Meta) error
	AppendLog(entries []Entry) error
	// RewriteLog atomically replaces the whole log (conflict truncation and
	// compaction).
	RewriteLog(entries []Entry) error

	SaveSnapshot(meta SnapshotMeta, data []byte) error
	// ReadSnapshot returns nil data if there is no snapshot.
	ReadSnapshot() (SnapshotMeta, []byte, error)

	Load() (Meta, []Entry, error)
}

// FileStorage layout in dir:
//
//	meta.bin      gob(Meta), replaced atomically
//	log.bin       append-only records: [4B len][4B crc32c][gob(Entry)]
//	snapshot.bin  [8B magic][8B index][8B term][4B crc32c][data], replaced atomically
//
// Files are flushed with plain fsync(2). On macOS that doesn't force the
// drive's own cache out; LAKESTORE_FULLFSYNC=1 switches to F_FULLFSYNC, which
// does and is much slower.
type FileStorage struct {
	mu      sync.Mutex
	snapMu  sync.Mutex
	dir     string
	logFile *os.File
}

var (
	useFullFsync  = os.Getenv("LAKESTORE_FULLFSYNC") == "1"
	crcTable      = crc32.MakeTable(crc32.Castagnoli)
	snapshotMagic = []byte("LKSNAP01")
)

const snapshotHeaderSize = 8 + 8 + 8 + 4

func fsyncFile(f *os.File) error {
	if useFullFsync {
		return f.Sync()
	}
	return syscall.Fsync(int(f.Fd()))
}

func NewFileStorage(dir string) (*FileStorage, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("raft storage: %w", err)
	}
	fs := &FileStorage{dir: dir}
	if err := fs.openLog(); err != nil {
		return nil, fmt.Errorf("raft storage: %w", err)
	}
	return fs, nil
}

func (fs *FileStorage) metaPath() string     { return filepath.Join(fs.dir, "meta.bin") }
func (fs *FileStorage) logPath() string      { return filepath.Join(fs.dir, "log.bin") }
func (fs *FileStorage) snapshotPath() string { return filepath.Join(fs.dir, "snapshot.bin") }

func (fs *FileStorage) openLog() error {
	f, err := os.OpenFile(fs.logPath(), os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0644)
	if err != nil {
		return err
	}
	fs.logFile = f
	return nil
}

func (fs *FileStorage) Close() error {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return fs.logFile.Close()
}

func atomicWrite(path string, chunks ...[]byte) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0644)
	if err != nil {
		return err
	}
	for _, c := range chunks {
		if _, err := f.Write(c); err != nil {
			f.Close()
			return err
		}
	}
	if err := fsyncFile(f); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer dir.Close()
	return fsyncFile(dir)
}

func readIfExists(path string) ([]byte, error) {
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return nil, nil
	}
	return data, err
}

func (fs *FileStorage) SaveMeta(meta Meta) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(&meta); err != nil {
		return err
	}
	return atomicWrite(fs.metaPath(), buf.Bytes())
}

func encodeLog(entries []Entry) ([]byte, error) {
	var buf, payload bytes.Buffer
	for i := range entries {
		payload.Reset()
		if err := gob.NewEncoder(&payload).Encode(&entries[i]); err != nil {
			return nil, err
		}
		var hdr [8]byte
		binary.LittleEndian.PutUint32(hdr[0:4], uint32(payload.Len()))
		binary.LittleEndian.PutUint32(hdr[4:8], crc32.Checksum(payload.Bytes(), crcTable))
		buf.Write(hdr[:])
		buf.Write(payload.Bytes())
	}
	return buf.Bytes(), nil
}

func (fs *FileStorage) AppendLog(entries []Entry) error {
	data, err := encodeLog(entries)
	if err != nil {
		return err
	}
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if _, err := fs.logFile.Write(data); err != nil {
		return err
	}
	return fsyncFile(fs.logFile)
}

func (fs *FileStorage) RewriteLog(entries []Entry) error {
	data, err := encodeLog(entries)
	if err != nil {
		return err
	}
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if err := atomicWrite(fs.logPath(), data); err != nil {
		return err
	}
	fs.logFile.Close()
	return fs.openLog()
}

func (fs *FileStorage) SaveSnapshot(meta SnapshotMeta, data []byte) error {
	fs.snapMu.Lock()
	defer fs.snapMu.Unlock()
	hdr := make([]byte, 0, snapshotHeaderSize)
	hdr = append(hdr, snapshotMagic...)
	hdr = binary.LittleEndian.AppendUint64(hdr, meta.Index)
	hdr = binary.LittleEndian.AppendUint64(hdr, meta.Term)
	hdr = binary.LittleEndian.AppendUint32(hdr, crc32.Checksum(data, crcTable))
	return atomicWrite(fs.snapshotPath(), hdr, data)
}

func (fs *FileStorage) ReadSnapshot() (SnapshotMeta, []byte, error) {
	return ReadSnapshotFile(fs.snapshotPath())
}

func (fs *FileStorage) Load() (Meta, []Entry, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()

	meta, err := ReadMetaFile(fs.metaPath())
	if err != nil {
		return meta, nil, err
	}
	entries, valid, err := readLog(fs.logPath())
	if err != nil {
		return meta, nil, err
	}

	// Cut off a torn tail now. Appending after it would hide the new entries
	// from the next Load.
	if info, err := os.Stat(fs.logPath()); err == nil && info.Size() > valid {
		if err := os.Truncate(fs.logPath(), valid); err != nil {
			return meta, nil, fmt.Errorf("raft storage: truncate torn log: %w", err)
		}
		if err := fsyncFile(fs.logFile); err != nil {
			return meta, nil, err
		}
	}
	return meta, entries, nil
}

// ReadMetaFile decodes a meta.bin without modifying it.
func ReadMetaFile(path string) (Meta, error) {
	var meta Meta
	data, err := readIfExists(path)
	if err != nil || len(data) == 0 {
		return meta, err
	}
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&meta); err != nil {
		return meta, fmt.Errorf("raft storage: decode meta: %w", err)
	}
	return meta, nil
}

// ReadLogFile decodes a log.bin up to its first damaged record, without
// modifying it.
func ReadLogFile(path string) ([]Entry, error) {
	entries, _, err := readLog(path)
	return entries, err
}

func readLog(path string) (entries []Entry, valid int64, err error) {
	data, err := readIfExists(path)
	if err != nil {
		return nil, 0, err
	}
	for rest := data; len(rest) >= 8; {
		length := uint64(binary.LittleEndian.Uint32(rest[0:4]))
		if uint64(len(rest)-8) < length {
			break
		}
		payload := rest[8 : 8+length]
		if crc32.Checksum(payload, crcTable) != binary.LittleEndian.Uint32(rest[4:8]) {
			break
		}
		var e Entry
		if gob.NewDecoder(bytes.NewReader(payload)).Decode(&e) != nil {
			break
		}
		entries = append(entries, e)
		valid += int64(8 + length)
		rest = rest[8+length:]
	}
	return entries, valid, nil
}

// ReadSnapshotFile decodes a snapshot.bin without modifying it. Files from
// before the header existed come back with a zero SnapshotMeta.
func ReadSnapshotFile(path string) (SnapshotMeta, []byte, error) {
	var meta SnapshotMeta
	data, err := readIfExists(path)
	if err != nil || len(data) == 0 {
		return meta, nil, err
	}
	if !bytes.HasPrefix(data, snapshotMagic) {
		return meta, data, nil
	}
	if len(data) < snapshotHeaderSize {
		return meta, nil, errors.New("raft storage: snapshot header truncated")
	}
	meta.Index = binary.LittleEndian.Uint64(data[8:16])
	meta.Term = binary.LittleEndian.Uint64(data[16:24])
	want := binary.LittleEndian.Uint32(data[24:28])
	data = data[snapshotHeaderSize:]
	if crc32.Checksum(data, crcTable) != want {
		return meta, nil, errors.New("raft storage: snapshot checksum mismatch")
	}
	return meta, data, nil
}

// MemoryStorage is an in-memory Storage for tests. Handing the same instance
// to a new Raft simulates a restart.
type MemoryStorage struct {
	mu       sync.Mutex
	meta     Meta
	log      []Entry
	snapMeta SnapshotMeta
	snapshot []byte
}

func NewMemoryStorage() *MemoryStorage { return &MemoryStorage{} }

func (ms *MemoryStorage) SaveMeta(meta Meta) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	ms.meta = meta
	return nil
}

func (ms *MemoryStorage) AppendLog(entries []Entry) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	ms.log = append(ms.log, entries...)
	return nil
}

func (ms *MemoryStorage) RewriteLog(entries []Entry) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	ms.log = append([]Entry(nil), entries...)
	return nil
}

func (ms *MemoryStorage) SaveSnapshot(meta SnapshotMeta, data []byte) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	ms.snapMeta = meta
	ms.snapshot = append([]byte(nil), data...)
	return nil
}

func (ms *MemoryStorage) ReadSnapshot() (SnapshotMeta, []byte, error) {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	return ms.snapMeta, append([]byte(nil), ms.snapshot...), nil
}

func (ms *MemoryStorage) Load() (Meta, []Entry, error) {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	return ms.meta, append([]Entry(nil), ms.log...), nil
}
