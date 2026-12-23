package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ashuthe1/LakeStore/api/pb"
	"github.com/ashuthe1/LakeStore/client"
	"github.com/ashuthe1/LakeStore/engine"
)

func getReq(key string) *pb.GetRequest { return &pb.GetRequest{Key: []byte(key)} }

func startSingle(t *testing.T, dir string, threshold uint64) *Node {
	t.Helper()
	addrs := freePorts(t, 2)
	node, err := NewNode(Config{
		ID: 1, ListenAddr: addrs[0], DebugAddr: addrs[1],
		Peers: map[uint64]string{1: addrs[0]}, DataDir: dir,
		SnapshotThreshold: threshold,
		EngineOptions:     &engine.Options{WriteBufferSize: 1 << 20},
		Logger:            log.New(io.Discard, "", 0),
	})
	if err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(5 * time.Second); !node.IsLeader(); {
		if time.Now().After(deadline) {
			t.Fatal("no leader")
		}
		time.Sleep(10 * time.Millisecond)
	}
	return node
}

// Losing engine state below the raft snapshot (power loss, or a crash halfway
// through installing one) must be repaired from the snapshot on boot.
func TestEngineBehindSnapshotIsRestoredOnBoot(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	node := startSingle(t, dir, 50)
	cl := client.New([]string{node.Addr()})
	ctx := context.Background()
	for i := 0; i < 200; i++ {
		if err := cl.Put(ctx, []byte(fmt.Sprintf("k%03d", i)), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	cl.Close()
	node.Close()
	if err := os.RemoveAll(filepath.Join(dir, "engine")); err != nil {
		t.Fatal(err)
	}

	node = startSingle(t, dir, 50)
	defer node.Close()
	cl = client.New([]string{node.Addr()})
	defer cl.Close()
	missing := 0
	for i := 0; i < 200; i++ {
		if _, err := cl.Get(ctx, []byte(fmt.Sprintf("k%03d", i))); err != nil {
			missing++
		}
	}
	if missing > 0 {
		t.Fatalf("%d of 200 committed keys are gone after restart", missing)
	}
}

func TestSingleNodeProposalsNeverHang(t *testing.T) {
	t.Parallel()
	node := startSingle(t, t.TempDir(), 8192)
	defer node.Close()
	for i := 0; i < 5000; i++ {
		start := time.Now()
		err := node.propose(Command{Op: OpPut, Key: []byte("k"), Value: []byte("v")})
		if err != nil || time.Since(start) > 2*time.Second {
			t.Fatalf("proposal %d: err=%v after %v", i, err, time.Since(start))
		}
	}
}

func TestScanLargerThanDefaultMessageSize(t *testing.T) {
	t.Parallel()
	node := startSingle(t, t.TempDir(), 8192)
	defer node.Close()
	cl := client.New([]string{node.Addr()})
	defer cl.Close()
	ctx := context.Background()
	val := bytes.Repeat([]byte("v"), 100<<10)
	for i := 0; i < 80; i++ {
		if err := cl.Put(ctx, []byte(fmt.Sprintf("big%03d", i)), val); err != nil {
			t.Fatal(err)
		}
	}
	pairs, err := cl.Scan(ctx, []byte("big"), 100)
	if err != nil || len(pairs) != 80 {
		t.Fatalf("scan returned %d pairs, err %v", len(pairs), err)
	}
}

func TestReservedKeysAreRejectedEverywhere(t *testing.T) {
	t.Parallel()
	node := startSingle(t, t.TempDir(), 8192)
	defer node.Close()
	cl := client.New([]string{node.Addr()})
	defer cl.Close()
	if err := cl.Delete(context.Background(), appliedKey); err == nil {
		t.Error("gRPC delete of the applied-index marker was accepted")
	}
	resp, err := http.Post("http://"+node.DebugAddr()+"/api/op", "application/json",
		strings.NewReader(`{"op":"put","key":"\u0000lakestore:applied_index","value":"x"}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode == 200 {
		t.Error("inspector write to a reserved key was accepted")
	}
}

func TestInspectorRejectsForeignOrigins(t *testing.T) {
	t.Parallel()
	node := startSingle(t, t.TempDir(), 8192)
	defer node.Close()
	req, _ := http.NewRequest("POST", "http://"+node.DebugAddr()+"/api/op",
		strings.NewReader(`{"op":"put","key":"pwned","value":"x"}`))
	req.Header.Set("Origin", "https://evil.example")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("a random website could write to the cluster: HTTP %d", resp.StatusCode)
	}
}

func TestIsolatedLeaderServesNoStaleReads(t *testing.T) {
	c := startCluster(t, 3)
	old := c.waitForLeader()
	ctx := context.Background()
	cl := client.New(c.addrs())
	defer cl.Close()
	if err := cl.Put(ctx, []byte("k"), []byte("old")); err != nil {
		t.Fatal(err)
	}

	c.nodes[old].faults.isolated.Store(true)
	var others []string
	for id, addr := range c.peers {
		if id != old {
			others = append(others, addr)
		}
	}
	majority := client.New(others)
	defer majority.Close()
	written := make(chan error, 1)
	go func() { written <- majority.Put(ctx, []byte("k"), []byte("new")) }()

	kv := &kvService{node: c.nodes[old]}
	if err := <-written; err != nil {
		t.Fatal(err)
	}
	if resp, err := kv.Get(ctx, getReq("k")); err == nil {
		t.Fatalf("isolated old leader answered a consistent read with %q", resp.Value)
	}

	c.nodes[old].faults.isolated.Store(false)
	if v, err := cl.Get(ctx, []byte("k")); err != nil || string(v) != "new" {
		t.Fatalf("after healing: %q, %v", v, err)
	}
}

// One writer counts up while leaders keep getting cut off. A read must never
// return less than what was acknowledged before it started.
func TestReadsStayLinearizableThroughPartitions(t *testing.T) {
	c := startCluster(t, 3)
	c.waitForLeader()
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	key := []byte("counter")

	var acked atomic.Int64
	var reads atomic.Int64
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		cl := client.New(c.addrs())
		defer cl.Close()
		for i := int64(1); ctx.Err() == nil; i++ {
			if cl.Put(ctx, key, []byte(fmt.Sprint(i))) == nil {
				acked.Store(i)
			}
		}
	}()
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cl := client.New(c.addrs())
			defer cl.Close()
			for ctx.Err() == nil {
				floor := acked.Load()
				v, err := cl.Get(ctx, key)
				if err != nil {
					continue
				}
				var got int64
				fmt.Sscan(string(v), &got)
				if got < floor {
					t.Errorf("stale read: got %d after %d was acknowledged", got, floor)
					return
				}
				reads.Add(1)
			}
		}()
	}

	for round := 0; round < 4; round++ {
		time.Sleep(400 * time.Millisecond)
		leader := c.waitForLeader()
		c.nodes[leader].faults.isolated.Store(true)
		time.Sleep(1500 * time.Millisecond)
		c.nodes[leader].faults.isolated.Store(false)
	}
	time.Sleep(500 * time.Millisecond)
	stop()
	wg.Wait()
	if acked.Load() < 20 || reads.Load() < 20 {
		t.Fatalf("too little progress to mean anything: %d writes, %d reads", acked.Load(), reads.Load())
	}
}

func TestLargeSnapshotInstallsWhileReadsContinue(t *testing.T) {
	c := startClusterDebug(t, 3, 64, "127.0.0.1:0")
	leader := c.waitForLeader()
	follower := leader%3 + 1
	node := c.nodes[follower]
	node.faults.isolated.Store(true)

	ctx := context.Background()
	cl := client.New(c.addrs())
	defer cl.Close()
	val := bytes.Repeat([]byte("v"), 32<<10)
	const keys = 300
	for i := 0; i < keys; i++ {
		if err := cl.Put(ctx, []byte(fmt.Sprintf("s%04d", i)), val); err != nil {
			t.Fatal(err)
		}
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if _, _, err := node.fsm.Get([]byte("s0001")); err != nil {
					t.Errorf("read during restore: %v", err)
					return
				}
				if _, _, err := node.fsm.Scan(nil, 50, maxScanBytes); err != nil {
					t.Errorf("scan during restore: %v", err)
					return
				}
			}
		}()
	}
	node.faults.isolated.Store(false)
	want := c.nodes[leader].rf.CommitIndex()
	waitCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	err := node.fsm.WaitApplied(waitCtx, want)
	close(stop)
	wg.Wait()
	if err != nil {
		t.Fatalf("follower stuck at %d of %d", node.fsm.LastApplied(), want)
	}
	installed := false
	for _, ev := range node.history.since(0) {
		installed = installed || ev.Type == "snapshot_installed"
	}
	if !installed {
		t.Fatal("follower caught up without a snapshot, so this tested nothing")
	}
	pairs, _, err := node.fsm.Scan([]byte("s"), keys+1, 1<<30)
	if err != nil || len(pairs) != keys {
		t.Fatalf("follower has %d of %d keys, err %v", len(pairs), keys, err)
	}
}

func TestSecondCopyOfNodeIsRefused(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	node := startSingle(t, dir, 8192)
	defer node.Close()
	if err := node.propose(Command{Op: OpPut, Key: []byte("k"), Value: []byte("v")}); err != nil {
		t.Fatal(err)
	}
	addr := freePorts(t, 1)[0]
	second, err := NewNode(Config{ID: 1, ListenAddr: addr, Peers: map[uint64]string{1: addr},
		DataDir: dir, Logger: log.New(io.Discard, "", 0)})
	if err == nil {
		second.Close()
		t.Fatal("two nodes opened the same data directory")
	}
	if v, found, err := node.fsm.Get([]byte("k")); err != nil || !found || string(v) != "v" {
		t.Fatalf("running node was damaged: %q %v %v", v, found, err)
	}
}

func TestInspectorTracesAndFaults(t *testing.T) {
	c := startClusterDebug(t, 3, 8192, "127.0.0.1:0")
	leader := c.waitForLeader()
	node := c.nodes[leader]
	base := "http://" + node.DebugAddr()
	post := func(path, body string, out any) int {
		t.Helper()
		resp, err := http.Post(base+path, "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if out != nil {
			if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
				t.Fatal(err)
			}
		}
		return resp.StatusCode
	}

	var put struct{ Trace traceReport }
	if code := post("/api/op", `{"op":"put","key":"a","value":"1"}`, &put); code != 200 {
		t.Fatalf("put: HTTP %d", code)
	}
	at := map[string]int{}
	acks := 0
	for i, s := range put.Trace.Steps {
		if s.Name == "acked" {
			acks++
			continue
		}
		at[s.Name] = i
	}
	if acks != 2 || !(at["received"] < at["appended"] && at["appended"] < at["commit"] && at["commit"] < at["applied"]) {
		t.Fatalf("trace doesn't tell the story of the write: %+v", put.Trace.Steps)
	}
	follower := c.nodes[leader%3+1]
	for deadline := time.Now().Add(2 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		var names []string
		for _, s := range follower.history.steps(put.Trace.Index, put.Trace.Term) {
			names = append(names, s.Name)
		}
		if strings.Join(names, " ") == "appended commit applied" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("follower's part of the trace: %v", names)
		}
	}

	var get struct {
		Found bool
		Path  struct{ Outcome string }
	}
	if code := post("/api/op", `{"op":"get","key":"a"}`, &get); code != 200 || !get.Found || get.Path.Outcome != "found" {
		t.Fatalf("get: HTTP %d %+v", code, get)
	}

	for _, action := range []string{"flush", "compact"} {
		if code := post("/api/storage", `{"action":"`+action+`"}`, nil); code != 200 {
			t.Fatalf("%s: HTTP %d", action, code)
		}
	}
	if code := post("/api/storage", `{"action":"format"}`, nil); code != 400 {
		t.Fatalf("unknown action: HTTP %d", code)
	}
	resp, err := http.Get(base + "/api/state?key=a")
	if err != nil {
		t.Fatal(err)
	}
	var state struct {
		Storage struct {
			Levels []struct {
				Files []struct{ Versions []struct{ Value string } }
			}
		}
	}
	err = json.NewDecoder(resp.Body).Decode(&state)
	resp.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	if l1 := state.Storage.Levels[1].Files; len(l1) != 1 || len(l1[0].Versions) != 1 || l1[0].Versions[0].Value != "1" {
		t.Fatalf("key isn't shown in L1 after flush and compaction: %+v", state.Storage.Levels)
	}

	if code := post("/api/fault", `{"isolated":true}`, nil); code != 200 {
		t.Fatalf("fault: HTTP %d", code)
	}
	for deadline := time.Now().Add(5 * time.Second); node.IsLeader(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("isolated leader never stepped down")
		}
	}
	post("/api/fault", `{}`, nil)
}

func TestNothingIsTrackedWithoutInspector(t *testing.T) {
	c := startCluster(t, 3)
	node := c.nodes[c.waitForLeader()]
	if err := node.propose(Command{Op: OpPut, Key: []byte("k"), Value: []byte("v")}); err != nil {
		t.Fatal(err)
	}
	node.fsm.Get([]byte("k"))
	state, err := node.fsm.debug(func(db *engine.DB) (string, error) { return db.DebugJSON(0) })
	if err != nil {
		t.Fatal(err)
	}
	if node.history != nil || !strings.Contains(state, `"gets":0`) || !strings.Contains(state, `"writes":0`) {
		t.Fatal("a node without an inspector is keeping records")
	}
}

// The inspector shows real source. Renaming a function or a line it points at
// must fail here rather than in the browser.
func TestEveryStoryStepHasItsCode(t *testing.T) {
	code, err := loadCode()
	if err != nil {
		t.Fatal(err)
	}
	stories, err := uiFiles.ReadFile("ui/stories.js")
	if err != nil {
		t.Fatal(err)
	}
	used := 0
	for _, list := range regexp.MustCompile(`code: [^{}\n]*?\[[^\]]*\](?: : \[[^\]]*\])?`).FindAllString(string(stories), -1) {
		for _, id := range regexp.MustCompile(`"(\w+)"`).FindAllStringSubmatch(list, -1) {
			if id[1] == "bloom_skip" {
				continue
			}
			used++
			if s, ok := code[id[1]]; !ok || len(s.Marks) == 0 || !strings.Contains(s.Code, "\n") {
				t.Errorf("stories.js refers to %q, which has no usable code", id[1])
			}
		}
	}
	if used < 30 {
		t.Fatalf("found only %d references, so the pattern is probably off", used)
	}
}

func TestDataPageWorksWithoutInspector(t *testing.T) {
	c := startCluster(t, 3)
	c.waitForLeader()
	addr := freePorts(t, 1)[0]
	id := c.waitForLeader()%3 + 1 // a follower has to forward everything
	c.stopNode(id)
	c.httpAddr = addr
	c.startNode(id)
	base := "http://" + addr

	do := func(method, query, body string) (int, map[string]any, string) {
		t.Helper()
		req, _ := http.NewRequest(method, base+query, strings.NewReader(body))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		var out map[string]any
		json.Unmarshal(raw, &out)
		return resp.StatusCode, out, string(raw)
	}

	for _, k := range []string{"a/1", "a/2", "a/3", "b"} {
		if code, out, _ := do("PUT", "/api/kv?key="+url.QueryEscape(k), "value of "+k); code != 200 {
			t.Fatalf("put %s: %d %v", k, code, out)
		}
	}
	if code, out, _ := do("GET", "/api/kv?key=a/2", ""); code != 200 || out["value"] != "value of a/2" {
		t.Fatalf("get: %d %v", code, out)
	}
	if code, _, raw := do("GET", "/api/kv?key=a/2&raw=1", ""); code != 200 || raw != "value of a/2" {
		t.Fatalf("raw get: %d %q", code, raw)
	}
	if code, out, _ := do("GET", "/api/kv?key=nope", ""); code != 404 || out["found"] != false {
		t.Fatalf("missing key: %d %v", code, out)
	}
	if code, _, _ := do("PUT", "/api/kv?key=", "x"); code != 400 {
		t.Fatalf("empty key: %d", code)
	}

	list := func(query string) (keys []string, more bool) {
		_, out, raw := do("GET", "/api/keys?"+query, "")
		if out["keys"] == nil {
			t.Fatalf("list %s: %s", query, raw)
		}
		for _, k := range out["keys"].([]any) {
			keys = append(keys, k.(map[string]any)["key"].(string))
		}
		return keys, out["more"].(bool)
	}
	if keys, more := list("prefix=a/&limit=2"); fmt.Sprint(keys) != "[a/1 a/2]" || !more {
		t.Fatalf("first page: %v, more %v", keys, more)
	}
	if keys, more := list("prefix=a/&limit=2&after=a/2"); fmt.Sprint(keys) != "[a/3]" || more {
		t.Fatalf("second page: %v, more %v", keys, more)
	}

	if code, _, _ := do("DELETE", "/api/kv?key=b", ""); code != 200 {
		t.Fatalf("delete: %d", code)
	}
	if code, _, _ := do("GET", "/api/kv?key=b", ""); code != 404 {
		t.Fatalf("deleted key: %d", code)
	}
	if code, _, raw := do("GET", "/", ""); code != 200 || !strings.Contains(raw, "LakeStore Data") {
		t.Fatalf("page: %d", code)
	}
	if code, _, _ := do("GET", "/api/state", ""); code != 404 {
		t.Fatalf("inspector is reachable without demo mode: %d", code)
	}
	if c.nodes[id].history != nil {
		t.Fatal("the data page turned tracking on")
	}
}
