package server

// The inspector: an optional HTTP server on each node that shows its internal
// state and lets the UI drive the cluster. Reading state never disturbs the
// data path. Writes take the same route as a gRPC client's.

import (
	"bytes"
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	mrand "math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ashuthe1/LakeStore/engine"
	"github.com/ashuthe1/LakeStore/raft"
)

//go:embed ui
var uiFiles embed.FS

const (
	debugValuePreview = 128
	debugStateOps     = 8  // operations shown per entry in /api/state
	debugFileOps      = 50 // and in the log.bin viewer
	debugFileEntries  = 2000
	maxLoadOps        = 200000
	maxFaultDelay     = 2 * time.Second
)

type debugOp struct {
	Op             string `json:"op"`
	Key            string `json:"key"`
	Value          string `json:"value,omitempty"`
	ValueLen       int    `json:"value_len,omitempty"`
	ValueTruncated bool   `json:"value_truncated,omitempty"`
}

type debugLogEntry struct {
	Index   uint64    `json:"index"`
	Term    uint64    `json:"term"`
	Bytes   int       `json:"bytes"`
	Noop    bool      `json:"noop"`
	OpCount int       `json:"op_count"`
	Ops     []debugOp `json:"ops,omitempty"`
}

type debugFile struct {
	Dir  string `json:"dir"`
	Name string `json:"name"`
	Size int64  `json:"size"`
}

func previewString(b []byte) (string, bool) {
	if len(b) > debugValuePreview {
		return string(b[:debugValuePreview]), true
	}
	return string(b), false
}

func decodeLogEntry(index, term uint64, data []byte, maxOps int) debugLogEntry {
	e := debugLogEntry{Index: index, Term: term, Bytes: len(data), Noop: len(data) == 0}
	cmds, err := DecodeCommands(data)
	if err != nil {
		e.Ops = []debugOp{{Op: "UNPARSEABLE", Key: err.Error()}}
		return e
	}
	e.OpCount = len(cmds)
	for _, c := range cmds[:min(maxOps, len(cmds))] {
		op := debugOp{Op: "DEL", Key: string(c.Key)}
		if c.Op == OpPut {
			op.Op = "PUT"
			op.Value, op.ValueTruncated = previewString(c.Value)
			op.ValueLen = len(c.Value)
		}
		e.Ops = append(e.Ops, op)
	}
	return e
}

func listDir(root, label string) []debugFile {
	var out []debugFile
	entries, _ := os.ReadDir(root)
	for _, e := range entries {
		if info, err := e.Info(); err == nil && !e.IsDir() {
			out = append(out, debugFile{Dir: label, Name: e.Name(), Size: info.Size()})
		}
	}
	return out
}

func guessDebugPeers(peers map[uint64]string) map[uint64]string {
	out := make(map[uint64]string, len(peers))
	for id, addr := range peers {
		if host, port, err := net.SplitHostPort(addr); err == nil {
			if p, err := strconv.Atoi(port); err == nil {
				out[id] = net.JoinHostPort(host, strconv.Itoa(p+1000))
			}
		}
	}
	return out
}

func (n *Node) startDebugServer(addr string) error {
	ui, err := fs.Sub(uiFiles, "ui")
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	files := http.FileServerFS(ui)
	mux.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-cache")
		files.ServeHTTP(w, r)
	})
	mux.HandleFunc("GET /api/state", n.handleState)
	mux.HandleFunc("GET /api/explain", n.handleExplain)
	mux.HandleFunc("GET /api/trace", n.handleTrace)
	mux.HandleFunc("GET /api/sst", n.handleSSTable)
	mux.HandleFunc("GET /api/file", n.handleFileDump)
	mux.HandleFunc("POST /api/op", n.handleDebugOp)
	mux.HandleFunc("POST /api/load", n.handleDebugLoad)
	mux.HandleFunc("POST /api/fault", n.handleFault)
	mux.HandleFunc("POST /api/storage", n.handleStorage)

	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("debug listen: %w", err)
	}
	n.debugListener = listener
	n.debugSrv = &http.Server{Handler: n.guard(mux), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := n.debugSrv.Serve(listener); err != nil && err != http.ErrServerClosed {
			n.logger.Printf("debug server: %v", err)
		}
	}()
	n.logger.Printf("inspector on http://%s", listener.Addr())
	return nil
}

func (n *Node) stopDebugServer() {
	if n.debugSrv != nil {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if n.debugSrv.Shutdown(ctx) != nil {
			n.debugSrv.Close()
		}
	}
}

// DebugAddr returns the inspector's address, or "" if it is off.
func (n *Node) DebugAddr() string {
	if n.debugListener == nil {
		return ""
	}
	return n.debugListener.Addr().String()
}

func isLoopback(host string) bool {
	ip := net.ParseIP(host)
	return host == "localhost" || (ip != nil && ip.IsLoopback())
}

// guard keeps other websites the user visits from driving the inspector.
// Browsers may call it from the page of any node in the cluster and nowhere
// else, and a domain name that merely resolves here isn't accepted as a host.
func (n *Node) guard(next http.Handler) http.Handler {
	configured, _, _ := net.SplitHostPort(n.cfg.DebugAddr)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host, _, err := net.SplitHostPort(r.Host)
		if err != nil {
			host = r.Host
		}
		if net.ParseIP(host) == nil && host != "localhost" && host != configured {
			writeError(w, http.StatusForbidden, "unexpected Host header")
			return
		}
		if origin := r.Header.Get("Origin"); origin != "" {
			if !n.allowedOrigin(origin, r.Host) {
				writeError(w, http.StatusForbidden, "origin not allowed")
				return
			}
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Set("Vary", "Origin")
		}
		next.ServeHTTP(w, r)
	})
}

func (n *Node) allowedOrigin(origin, self string) bool {
	u, err := url.Parse(origin)
	if err != nil || u.Host == "" {
		return false
	}
	if u.Host == self {
		return true
	}
	for _, peer := range n.cfg.DebugPeers {
		host, port, err := net.SplitHostPort(peer)
		if err != nil {
			continue
		}
		if port == u.Port() && (host == u.Hostname() || (isLoopback(host) && isLoopback(u.Hostname()))) {
			return true
		}
	}
	return false
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

// writeOpError maps a failed operation to a response. Not being the leader is
// a 409 that says where to go instead.
func (n *Node) writeOpError(w http.ResponseWriter, err error) {
	var invalid invalidError
	switch {
	case errors.Is(err, errNotLeader):
		writeJSON(w, http.StatusConflict, map[string]string{
			"error": err.Error(), "leader_debug": n.cfg.DebugPeers[n.rf.LeaderID()]})
	case errors.As(err, &invalid):
		writeError(w, http.StatusBadRequest, err.Error())
	default:
		writeError(w, http.StatusServiceUnavailable, err.Error())
	}
}

func queryInt(r *http.Request, name string, def, limit int) int {
	v, err := strconv.Atoi(r.URL.Query().Get(name))
	if err != nil || v < 0 {
		return def
	}
	return min(v, limit)
}

func (n *Node) handleState(w http.ResponseWriter, r *http.Request) {
	entries := queryInt(r, "entries", 200, 2000)
	since, _ := strconv.ParseUint(r.URL.Query().Get("since"), 10, 64)

	info := n.rf.Debug(queryInt(r, "log", 200, 1000))
	decoded := make([]debugLogEntry, 0, len(info.RecentEntries))
	for _, e := range info.RecentEntries {
		decoded = append(decoded, decodeLogEntry(e.Index, e.Term, e.Data, debugStateOps))
	}
	info.RecentEntries = nil

	engineJSON, err := n.fsm.debug(func(db *engine.DB) (string, error) { return db.DebugJSON(entries) })
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	var storage json.RawMessage
	if key := r.URL.Query().Get("key"); key != "" {
		out, err := n.fsm.debug(func(db *engine.DB) (string, error) { return db.DebugKeyJSON([]byte(key)) })
		if err != nil {
			writeError(w, http.StatusServiceUnavailable, err.Error())
			return
		}
		storage = json.RawMessage(out)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"storage":            storage,
		"node_id":            n.cfg.ID,
		"listen_addr":        n.cfg.ListenAddr,
		"peers":              n.cfg.Peers,
		"debug_peers_hint":   n.cfg.DebugPeers,
		"snapshot_threshold": n.cfg.SnapshotThreshold,
		"started":            n.started.UnixMilli(),
		"now":                time.Now().UnixMilli(),
		"fsm_applied":        n.fsm.LastApplied(),
		"fault": map[string]any{
			"isolated": n.faults.isolated.Load(),
			"delay_ms": time.Duration(n.faults.delay.Load()).Milliseconds(),
		},
		"raft":             info,
		"raft_log_decoded": decoded,
		"engine":           json.RawMessage(engineJSON),
		"events":           n.history.since(since),
		"disk": append(
			listDir(filepath.Join(n.cfg.DataDir, "engine"), "engine"),
			listDir(filepath.Join(n.cfg.DataDir, "raft"), "raft")...),
	})
}

func (n *Node) explain(key []byte) (json.RawMessage, error) {
	out, err := n.fsm.debug(func(db *engine.DB) (string, error) { return db.DebugGetJSON(key) })
	return json.RawMessage(out), err
}

func (n *Node) handleExplain(w http.ResponseWriter, r *http.Request) {
	out, err := n.explain([]byte(r.URL.Query().Get("key")))
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, out)
}

func (n *Node) handleSSTable(w http.ResponseWriter, r *http.Request) {
	num, err := strconv.ParseUint(r.URL.Query().Get("file"), 10, 64)
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad ?file= parameter")
		return
	}
	out, err := n.fsm.debug(func(db *engine.DB) (string, error) { return db.DebugSSTableJSON(num) })
	if err != nil {
		writeError(w, http.StatusNotFound, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, json.RawMessage(out))
}

func (n *Node) handleFileDump(w http.ResponseWriter, r *http.Request) {
	dir, name := r.URL.Query().Get("dir"), r.URL.Query().Get("name")
	if name == "" || strings.ContainsAny(name, "/\\") || (dir != "engine" && dir != "raft") {
		writeError(w, http.StatusBadRequest, "bad dir/name")
		return
	}
	kind, data, err := n.decodeFile(dir, name)
	if err != nil {
		writeError(w, http.StatusNotFound, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"kind": kind, "data": data})
}

func (n *Node) decodeFile(dir, name string) (kind string, data any, err error) {
	path := filepath.Join(n.cfg.DataDir, dir, name)
	if dir == "raft" {
		return decodeRaftFile(path, name)
	}

	numbered := func(num string, decode func(*engine.DB, uint64) (string, error)) (json.RawMessage, error) {
		v, err := strconv.ParseUint(num, 10, 64)
		if err != nil {
			return nil, err
		}
		out, err := n.fsm.debug(func(db *engine.DB) (string, error) { return decode(db, v) })
		return json.RawMessage(out), err
	}
	if num, ok := strings.CutSuffix(name, ".ldb"); ok {
		data, err = numbered(num, (*engine.DB).DebugSSTableJSON)
		return "sstable", data, err
	}
	if num, ok := strings.CutSuffix(name, ".log"); ok {
		data, err = numbered(num, (*engine.DB).DebugWALJSON)
		return "wal", data, err
	}
	if num, ok := strings.CutPrefix(name, "MANIFEST-"); ok {
		data, err = numbered(num, (*engine.DB).DebugManifestJSON)
		return "manifest", data, err
	}
	switch name {
	case "CURRENT":
		content, err := os.ReadFile(path)
		return "current", map[string]string{"content": strings.TrimSpace(string(content))}, err
	case "LOCK":
		return "lock", map[string]string{}, nil
	}
	return "", nil, fmt.Errorf("no viewer for %s", name)
}

func decodeRaftFile(path, name string) (kind string, data any, err error) {
	switch name {
	case "meta.bin":
		meta, err := raft.ReadMetaFile(path)
		return "raft_meta", map[string]uint64{
			"term": meta.Term, "voted_for": meta.VotedFor,
			"snapshot_index": meta.SnapshotIndex, "snapshot_term": meta.SnapshotTerm,
		}, err

	case "log.bin":
		entries, err := raft.ReadLogFile(path)
		if err != nil {
			return "", nil, err
		}
		decoded := []debugLogEntry{}
		for _, e := range entries[max(0, len(entries)-debugFileEntries):] {
			decoded = append(decoded, decodeLogEntry(e.Index, e.Term, e.Data, debugFileOps))
		}
		return "raft_log", map[string]any{
			"entry_count":    len(entries),
			"entries_capped": len(entries) > debugFileEntries,
			"entries":        decoded,
		}, nil

	case "snapshot.bin":
		_, raw, err := raft.ReadSnapshotFile(path)
		if err != nil {
			return "", nil, err
		}
		if raw == nil {
			return "", nil, os.ErrNotExist
		}
		summary, err := DecodeSnapshotForDebug(raw, 200)
		if err != nil {
			return "", nil, err
		}
		summary["total_bytes"] = len(raw)
		return "raft_snapshot", summary, nil
	}
	return "", nil, fmt.Errorf("no viewer for %s", name)
}

func (n *Node) handleDebugOp(w http.ResponseWriter, r *http.Request) {
	var req struct{ Op, Key, Value string }
	body := http.MaxBytesReader(w, r.Body, 2*maxValueSize)
	if err := json.NewDecoder(body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "need {op, key, value?}")
		return
	}
	key := []byte(req.Key)

	switch req.Op {
	case "put", "del":
		cmd := Command{Op: OpDelete, Key: key}
		if req.Op == "put" {
			cmd = Command{Op: OpPut, Key: key, Value: []byte(req.Value)}
		}
		trace := &opTrace{start: time.Now()}
		if err := n.proposeTraced(cmd, trace); err != nil {
			n.writeOpError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "node": n.cfg.ID, "trace": n.finishTrace(trace)})

	case "get":
		if err := validateKey(key); err != nil {
			n.writeOpError(w, err)
			return
		}
		start := time.Now()
		if err := n.readBarrier(r.Context()); err != nil {
			n.writeOpError(w, err)
			return
		}
		confirmed := time.Now()
		// Explained before the read, which puts the block into the cache.
		path, err := n.explain(key)
		if err != nil {
			n.writeOpError(w, err)
			return
		}
		reading := time.Now()
		val, found, err := n.fsm.Get(key)
		done := confirmed.Add(time.Since(reading))
		if err != nil {
			n.writeOpError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok": true, "node": n.cfg.ID, "found": found, "value": string(val), "path": path,
			"trace": traceReport{Steps: []traceStep{
				{Name: "received", At: start.UnixMicro()},
				{Name: "leadership_confirmed", At: confirmed.UnixMicro()},
				{Name: "engine_read", At: done.UnixMicro()},
			}},
		})

	default:
		writeError(w, http.StatusBadRequest, "op must be put, get or del")
	}
}

// finishTrace gives the slower followers a moment to acknowledge as well, so
// the trace shows the whole cluster and not only the majority.
func (n *Node) finishTrace(t *opTrace) traceReport {
	for deadline := time.Now().Add(150 * time.Millisecond); time.Now().Before(deadline); {
		waiting := false
		for _, p := range n.rf.Debug(0).PeerProgress {
			waiting = waiting || (p.Reachable && p.MatchIndex < t.index)
		}
		if !waiting {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	steps := []traceStep{{Name: "received", At: t.start.UnixMicro()}, {Name: "batched", At: t.batched.UnixMicro()}}
	return traceReport{Index: t.index, Term: t.term, Batch: t.batch, Steps: append(steps, n.history.steps(t.index, t.term)...)}
}

// handleTrace tells when an entry reached each stage on this node.
func (n *Node) handleTrace(w http.ResponseWriter, r *http.Request) {
	index, err := strconv.ParseUint(r.URL.Query().Get("index"), 10, 64)
	term, err2 := strconv.ParseUint(r.URL.Query().Get("term"), 10, 64)
	if err != nil || err2 != nil {
		writeError(w, http.StatusBadRequest, "need ?index= and ?term=")
		return
	}
	writeJSON(w, http.StatusOK, traceReport{Index: index, Term: term, Steps: n.history.steps(index, term)})
}

// handleDebugLoad writes n keys through the normal pipeline. With key_space
// set they are drawn from that many keys, so later writes shadow earlier ones
// and compaction has something to drop.
func (n *Node) handleDebugLoad(w http.ResponseWriter, r *http.Request) {
	var req struct {
		N         int `json:"n"`
		ValueSize int `json:"value_size"`
		KeySpace  int `json:"key_space"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "need {n, value_size?, key_space?}")
		return
	}
	if req.N <= 0 || req.N > maxLoadOps {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("n must be 1..%d", maxLoadOps))
		return
	}
	if req.ValueSize <= 0 {
		req.ValueSize = 100
	}
	value := bytes.Repeat([]byte("x"), min(req.ValueSize, 4096))
	if !n.IsLeader() {
		n.writeOpError(w, errNotLeader)
		return
	}

	run := mrand.Uint32()
	start := time.Now()
	n.history.record("load", 0, fmt.Sprintf("%d writes of %d bytes", req.N, len(value)))

	var wg sync.WaitGroup
	var next, done, failed atomic.Int64
	var lastErr atomic.Value
	for range min(64, req.N) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for r.Context().Err() == nil {
				i := next.Add(1)
				if i > int64(req.N) {
					return
				}
				key := fmt.Sprintf("load_%08x_%06d", run, i)
				if req.KeySpace > 0 {
					key = fmt.Sprintf("hot_%06d", mrand.IntN(req.KeySpace))
				}
				err := n.propose(Command{Op: OpPut, Key: []byte(key), Value: value})
				if errors.Is(err, errNotLeader) || errors.Is(err, errShuttingDown) {
					next.Store(int64(req.N))
				}
				if err != nil {
					failed.Add(1)
					lastErr.Store(err.Error())
				} else {
					done.Add(1)
				}
			}
		}()
	}
	wg.Wait()

	elapsed := time.Since(start)
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":          failed.Load() == 0,
		"requested":   req.N,
		"written":     done.Load(),
		"failed":      failed.Load(),
		"error":       lastErr.Load(),
		"duration_ms": elapsed.Milliseconds(),
		"ops_per_sec": int(float64(done.Load()) / elapsed.Seconds()),
	})
}

// handleStorage does right away what the engine would do on its own later:
// flush the memtable, or compact the first level that has files.
func (n *Node) handleStorage(w http.ResponseWriter, r *http.Request) {
	var req struct{ Action string }
	actions := map[string]func(*engine.DB) error{
		"flush":   (*engine.DB).FlushMemtable,
		"compact": (*engine.DB).CompactDown,
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || actions[req.Action] == nil {
		writeError(w, http.StatusBadRequest, "need {action: flush|compact}")
		return
	}
	_, err := n.fsm.debug(func(db *engine.DB) (string, error) { return "", actions[req.Action](db) })
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

// handleFault cuts this node off from its peers or slows its Raft traffic
// down. Clients can still reach it, like in a real partition between nodes.
func (n *Node) handleFault(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Isolated bool  `json:"isolated"`
		DelayMs  int64 `json:"delay_ms"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "need {isolated, delay_ms}")
		return
	}
	delay := min(max(0, time.Duration(req.DelayMs)*time.Millisecond), maxFaultDelay)
	if n.faults.isolated.Swap(req.Isolated) != req.Isolated {
		note := "network to the other nodes restored"
		if req.Isolated {
			note = "cut off from the other nodes"
		}
		n.history.record("fault", 0, note)
	}
	if n.faults.delay.Swap(int64(delay)) != int64(delay) {
		n.history.record("fault", 0, fmt.Sprintf("raft messages delayed by %v", delay))
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}
