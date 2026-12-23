// Package client is a leader-following Go client for a LakeStore cluster.
//
// Requests are retried through elections and node failures. A write whose
// outcome was lost along the way is sent again, so it may be applied twice:
// harmless on its own, but it can overwrite a write another client made in
// between.
package client

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ashuthe1/LakeStore/api/pb"
	"github.com/ashuthe1/LakeStore/internal/rpc"
)

const (
	requestTimeout = 5 * time.Second
	maxRetries     = 12
	retryBackoff   = 250 * time.Millisecond
)

// Client talks to a LakeStore cluster.
type Client struct {
	mu     sync.Mutex
	addrs  []string // seed addresses
	leader string   // last known leader address ("" = unknown)
	conns  map[string]*grpc.ClientConn
}

// New creates a client from a list of node addresses (any subset works;
// the leader is discovered automatically).
func New(addrs []string) *Client {
	return &Client{
		addrs: append([]string(nil), addrs...),
		conns: make(map[string]*grpc.ClientConn),
	}
}

func (c *Client) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, conn := range c.conns {
		conn.Close()
	}
	c.conns = make(map[string]*grpc.ClientConn)
}

func (c *Client) conn(addr string) (*grpc.ClientConn, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if conn, ok := c.conns[addr]; ok {
		return conn, nil
	}
	conn, err := rpc.Dial(addr)
	if err != nil {
		return nil, err
	}
	c.conns[addr] = conn
	return conn, nil
}

func (c *Client) kv(addr string) (pb.KVClient, error) {
	conn, err := c.conn(addr)
	if err != nil {
		return nil, err
	}
	return pb.NewKVClient(conn), nil
}

func (c *Client) randomNode() string { return c.addrs[rand.Intn(len(c.addrs))] }

func (c *Client) target() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.leader != "" {
		return c.leader
	}
	return c.randomNode()
}

// Leader returns the address of the node that answered the last request routed
// to the leader, or "".
func (c *Client) Leader() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.leader
}

func (c *Client) setLeader(addr string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.leader = addr
}

// parseLeaderHint extracts "leader_addr=..." from a not-leader error.
func parseLeaderHint(msg string) string {
	const marker = "leader_addr="
	i := strings.Index(msg, marker)
	if i < 0 {
		return ""
	}
	addr := msg[i+len(marker):]
	if j := strings.IndexAny(addr, " ,;"); j >= 0 {
		addr = addr[:j]
	}
	return strings.TrimSpace(addr)
}

func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type operation func(ctx context.Context, kv pb.KVClient) error

func (c *Client) call(ctx context.Context, addr string, op operation) error {
	kv, err := c.kv(addr)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	return op(ctx, kv)
}

// do runs op against the leader, following redirects and riding out elections.
func (c *Client) do(ctx context.Context, op operation) error {
	var lastErr error
	for attempt := 0; attempt < maxRetries; attempt++ {
		addr := c.target()
		err := c.call(ctx, addr, op)
		if err == nil {
			c.setLeader(addr)
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		lastErr = err

		backoff := retryBackoff
		switch st := status.Convert(err); st.Code() {
		case codes.FailedPrecondition:
			hint := parseLeaderHint(st.Message())
			c.setLeader(hint)
			if hint != "" {
				backoff /= 5
			}
		case codes.Unavailable, codes.DeadlineExceeded:
			c.setLeader("")
		default:
			return err
		}
		if err := sleep(ctx, backoff); err != nil {
			return err
		}
	}
	return fmt.Errorf("cluster unavailable after %d attempts: %w", maxRetries, lastErr)
}

// doAny runs op against whichever node answers first, in random order.
func (c *Client) doAny(ctx context.Context, op operation) error {
	var lastErr error
	for _, i := range rand.Perm(len(c.addrs)) {
		if lastErr = c.call(ctx, c.addrs[i], op); lastErr == nil {
			return nil
		}
		if code := status.Code(lastErr); code != codes.Unavailable && code != codes.DeadlineExceeded {
			return lastErr
		}
	}
	return lastErr
}

// Put writes a key-value pair (replicated, durable on commit).
func (c *Client) Put(ctx context.Context, key, value []byte) error {
	return c.do(ctx, func(ctx context.Context, kv pb.KVClient) error {
		_, err := kv.Put(ctx, &pb.PutRequest{Key: key, Value: value})
		return err
	})
}

// Delete removes a key.
func (c *Client) Delete(ctx context.Context, key []byte) error {
	return c.do(ctx, func(ctx context.Context, kv pb.KVClient) error {
		_, err := kv.Delete(ctx, &pb.DeleteRequest{Key: key})
		return err
	})
}

// ErrNotFound is returned by Get for missing keys.
var ErrNotFound = errors.New("key not found")

// Get is a linearizable read.
func (c *Client) Get(ctx context.Context, key []byte) ([]byte, error) {
	return c.get(ctx, key, false)
}

// GetStale reads one node's local state, which may lag behind.
func (c *Client) GetStale(ctx context.Context, key []byte) ([]byte, error) {
	return c.get(ctx, key, true)
}

func (c *Client) get(ctx context.Context, key []byte, stale bool) ([]byte, error) {
	var out []byte
	var found bool
	run := c.do
	if stale {
		run = c.doAny
	}
	err := run(ctx, func(ctx context.Context, kv pb.KVClient) error {
		resp, err := kv.Get(ctx, &pb.GetRequest{Key: key, AllowStale: stale})
		if err != nil {
			return err
		}
		found = resp.Found
		out = resp.Value
		return nil
	})
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, ErrNotFound
	}
	return out, nil
}

// Scan returns up to limit pairs from startKey on in key order, or all of them
// if limit <= 0. Large results take several requests, each linearizable on its
// own, so writes in between can show up in the later part.
func (c *Client) Scan(ctx context.Context, startKey []byte, limit int) ([][2][]byte, error) {
	var out [][2][]byte
	for {
		var resp *pb.ScanResponse
		err := c.do(ctx, func(ctx context.Context, kv pb.KVClient) (err error) {
			resp, err = kv.Scan(ctx, &pb.ScanRequest{StartKey: startKey, Limit: uint32(max(0, limit-len(out)))})
			return err
		})
		if err != nil {
			return nil, err
		}
		for _, p := range resp.Pairs {
			out = append(out, [2][]byte{p.Key, p.Value})
		}
		if !resp.More || len(resp.Pairs) == 0 {
			return out, nil
		}
		last := out[len(out)-1][0]
		startKey = append(append([]byte(nil), last...), 0)
	}
}

// Status queries one specific node (not leader-routed).
func (c *Client) Status(ctx context.Context, addr string) (*pb.StatusResponse, error) {
	kv, err := c.kv(addr)
	if err != nil {
		return nil, err
	}
	opCtx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	return kv.Status(opCtx, &pb.StatusRequest{})
}

// Addrs returns the seed addresses.
func (c *Client) Addrs() []string { return c.addrs }
