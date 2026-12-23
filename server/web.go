package server

// The HTTP side of a node: a page and a small API to read and write keys. It
// is a client like any other and goes through the client library and gRPC, so
// it works on every node and costs nothing while nobody uses it. In demo mode
// the inspector (debug.go) is served next to it.

import (
	"context"
	"embed"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ashuthe1/LakeStore/client"
)

//go:embed ui
var uiFiles embed.FS

const (
	maxShownValue  = 256 << 10
	maxListedKeys  = 500
	listedValue    = 120
	statusDeadline = time.Second
)

// webServer is one HTTP listener of a node.
type webServer struct {
	srv      *http.Server
	listener net.Listener
}

func (n *Node) startWeb(addr string, demo bool) (*webServer, error) {
	ui, err := fs.Sub(uiFiles, "ui")
	if err != nil {
		return nil, err
	}
	page := func(name string) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Cache-Control", "no-cache")
			http.ServeFileFS(w, r, ui, name)
		}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /data", page("data.html"))
	mux.HandleFunc("GET /{file}", func(w http.ResponseWriter, r *http.Request) {
		if name := r.PathValue("file"); isAsset(name) {
			page(name)(w, r)
			return
		}
		http.NotFound(w, r)
	})
	mux.HandleFunc("GET /api/info", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"node_id": n.cfg.ID, "demo": demo})
	})
	mux.HandleFunc("GET /api/cluster", n.handleCluster)
	mux.HandleFunc("GET /api/keys", n.handleListKeys)
	mux.HandleFunc("GET /api/kv", n.handleGetKey)
	mux.HandleFunc("PUT /api/kv", n.handlePutKey)
	mux.HandleFunc("DELETE /api/kv", n.handleDeleteKey)
	if demo {
		mux.HandleFunc("GET /{$}", page("index.html"))
		n.mountInspector(mux)
	} else {
		mux.Handle("GET /{$}", http.RedirectHandler("/data", http.StatusFound))
	}

	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("http listen: %w", err)
	}
	w := &webServer{
		listener: listener,
		srv:      &http.Server{Handler: n.guard(mux, addr), ReadHeaderTimeout: 5 * time.Second},
	}
	go func() {
		if err := w.srv.Serve(listener); err != nil && err != http.ErrServerClosed {
			n.logger.Printf("http server: %v", err)
		}
	}()
	return w, nil
}

func (w *webServer) stop() {
	if w == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if w.srv.Shutdown(ctx) != nil {
		w.srv.Close()
	}
}

func (w *webServer) addr() string {
	if w == nil {
		return ""
	}
	return w.listener.Addr().String()
}

func newWebClient(peers map[uint64]string) *client.Client {
	addrs := make([]string, 0, len(peers))
	for _, addr := range peers {
		addrs = append(addrs, addr)
	}
	return client.New(addrs)
}

// leaderNode names the node that answered the last leader-routed request.
func (n *Node) leaderNode() uint64 {
	addr := n.web.Leader()
	for id, peer := range n.cfg.Peers {
		if peer == addr {
			return id
		}
	}
	return 0
}

func writeClientError(w http.ResponseWriter, err error) {
	switch status.Code(err) {
	case codes.InvalidArgument:
		writeError(w, http.StatusBadRequest, status.Convert(err).Message())
	case codes.Unavailable, codes.DeadlineExceeded:
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{
			"error":  "no leader answered. More than half of the nodes have to be up and connected",
			"detail": err.Error(),
		})
	default:
		writeError(w, http.StatusServiceUnavailable, err.Error())
	}
}

// text returns v as JSON can carry it: as is if it is valid UTF-8, otherwise in
// base64.
func text(v []byte) (s string, isBase64 bool) {
	if utf8.Valid(v) {
		return string(v), false
	}
	return base64.StdEncoding.EncodeToString(v), true
}

func (n *Node) handleGetKey(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	get, node := n.web.Get, n.leaderNode
	if q.Has("stale") {
		get, node = n.web.GetStale, func() uint64 { return 0 }
	}
	start := time.Now()
	value, err := get(r.Context(), []byte(q.Get("key")))
	took := time.Since(start)
	found := !errors.Is(err, client.ErrNotFound)
	if err != nil && found {
		writeClientError(w, err)
		return
	}
	if q.Has("raw") {
		if !found {
			http.Error(w, "key not found", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Write(value)
		return
	}
	shown := value[:min(len(value), maxShownValue)]
	s, isBase64 := text(shown)
	code := http.StatusOK
	if !found {
		code = http.StatusNotFound
	}
	writeJSON(w, code, map[string]any{
		"found": found, "value": s, "base64": isBase64, "truncated": len(shown) < len(value),
		"size": len(value), "us": took.Microseconds(), "node": node(),
	})
}

func (n *Node) handlePutKey(w http.ResponseWriter, r *http.Request) {
	value, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxValueSize))
	if err != nil {
		writeError(w, http.StatusRequestEntityTooLarge, fmt.Sprintf("a value can be at most %d MB", maxValueSize>>20))
		return
	}
	n.writeKey(w, func() error { return n.web.Put(r.Context(), []byte(r.URL.Query().Get("key")), value) })
}

func (n *Node) handleDeleteKey(w http.ResponseWriter, r *http.Request) {
	n.writeKey(w, func() error { return n.web.Delete(r.Context(), []byte(r.URL.Query().Get("key"))) })
}

func (n *Node) writeKey(w http.ResponseWriter, write func() error) {
	start := time.Now()
	if err := write(); err != nil {
		writeClientError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "us": time.Since(start).Microseconds(), "node": n.leaderNode()})
}

type listedKey struct {
	Key    string `json:"key"`
	Binary bool   `json:"binary,omitempty"`
	Value  string `json:"value"`
	Size   int    `json:"size"`
}

// handleListKeys lists the keys with a prefix in order, continuing after a
// given one.
func (n *Node) handleListKeys(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	prefix, from := q.Get("prefix"), q.Get("prefix")
	if after := q.Get("after"); after != "" {
		from = after + "\x00"
	}
	limit := queryInt(r, "limit", 50, maxListedKeys)
	start := time.Now()
	pairs, err := n.web.Scan(r.Context(), []byte(from), limit+1)
	if err != nil {
		writeClientError(w, err)
		return
	}
	end := sort.Search(len(pairs), func(i int) bool { return !strings.HasPrefix(string(pairs[i][0]), prefix) })
	pairs = pairs[:end]
	more := len(pairs) > limit
	keys := []listedKey{}
	for _, kv := range pairs[:min(len(pairs), limit)] {
		k := listedKey{Size: len(kv[1])}
		k.Key, k.Binary = text(kv[0])
		k.Value = strings.ToValidUTF8(string(kv[1][:min(len(kv[1]), listedValue)]), "·")
		keys = append(keys, k)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"keys": keys, "more": more, "us": time.Since(start).Microseconds(), "node": n.leaderNode()})
}

type memberStatus struct {
	ID     uint64 `json:"id"`
	Addr   string `json:"addr"`
	Up     bool   `json:"up"`
	State  string `json:"state,omitempty"`
	Term   uint64 `json:"term,omitempty"`
	Commit uint64 `json:"commit,omitempty"`
}

func (n *Node) handleCluster(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), statusDeadline)
	defer cancel()
	var mu sync.Mutex
	var wg sync.WaitGroup
	members := []memberStatus{}
	for id, addr := range n.cfg.Peers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m := memberStatus{ID: id, Addr: addr}
			if st, err := n.web.Status(ctx, addr); err == nil {
				m.Up, m.State, m.Term, m.Commit = true, st.State, st.Term, st.CommitIndex
			}
			mu.Lock()
			defer mu.Unlock()
			members = append(members, m)
		}()
	}
	wg.Wait()
	sort.Slice(members, func(i, j int) bool { return members[i].ID < members[j].ID })
	writeJSON(w, http.StatusOK, members)
}
