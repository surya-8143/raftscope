package kv

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	kvv1 "github.com/surya-8143/raftscope/gen/kv/v1"
)

// ClientOptions tunes a Client.
type ClientOptions struct {
	// AttemptTimeout bounds one attempt against one server (default 1s).
	// The caller's context bounds the whole operation, retries included.
	AttemptTimeout time.Duration
	// Logf, if set, receives a line per failed attempt.
	Logf func(format string, args ...any)
}

// Client talks to a RaftScope cluster. It finds the leader by following
// NotLeader hints and trying other servers when one is unreachable, and it
// retries every write with the same session until it gets an answer, so
// each write executes exactly once.
//
// A Client is safe for concurrent use, but its writes are sent one at a
// time (a session has one outstanding write). Use several clients for
// concurrent writes.
type Client struct {
	endpoints []string
	opts      ClientOptions

	writeMu  sync.Mutex // one write at a time, in seq order
	clientID uint64
	seq      uint64

	mu     sync.Mutex
	conns  map[string]*grpc.ClientConn
	leader string // best guess of the leader's address
	next   int    // endpoint to try when there is no guess
}

// DialOptions are the options the client connects to a server with:
// plaintext, and reconnecting quickly, so that a restarted server is
// usable again within a second rather than after gRPC's default backoff of
// up to two minutes.
func DialOptions() []grpc.DialOption {
	return []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.Config{BaseDelay: 50 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: time.Second},
			MinConnectTimeout: time.Second,
		}),
	}
}

// NewClient returns a client for the servers at endpoints.
func NewClient(endpoints []string, opts ClientOptions) (*Client, error) {
	if len(endpoints) == 0 {
		return nil, errors.New("kv: no endpoints")
	}
	if opts.AttemptTimeout <= 0 {
		opts.AttemptTimeout = time.Second
	}
	return &Client{
		endpoints: endpoints,
		opts:      opts,
		clientID:  newClientID(),
		conns:     map[string]*grpc.ClientConn{},
		next:      rand.IntN(len(endpoints)),
	}, nil
}

func newClientID() uint64 {
	for {
		if id := rand.Uint64(); id != 0 {
			return id
		}
	}
}

// Close releases the client's connections.
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	var err error
	for _, conn := range c.conns {
		err = errors.Join(err, conn.Close())
	}
	c.conns = map[string]*grpc.ClientConn{}
	return err
}

func (c *Client) conn(addr string) (kvv1.KVServiceClient, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	conn, ok := c.conns[addr]
	if !ok {
		var err error
		conn, err = grpc.NewClient(addr, DialOptions()...)
		if err != nil {
			return nil, err
		}
		c.conns[addr] = conn
	}
	return kvv1.NewKVServiceClient(conn), nil
}

// target picks the server for the next attempt.
func (c *Client) target() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.leader != "" {
		return c.leader
	}
	addr := c.endpoints[c.next%len(c.endpoints)]
	c.next++
	return addr
}

func (c *Client) setLeader(addr string) {
	c.mu.Lock()
	c.leader = addr
	c.mu.Unlock()
}

// forget drops the leader guess if it is addr, so the next attempt tries
// another server.
func (c *Client) forget(addr string) {
	c.mu.Lock()
	if c.leader == addr {
		c.leader = ""
	}
	c.mu.Unlock()
}

// ForgetLeader drops the client's guess of the leader: the next request
// goes to the next server in the list, which answers it if it leads and
// redirects it otherwise. Tests use it to make requests reach every
// server.
func (c *Client) ForgetLeader() {
	c.mu.Lock()
	c.leader = ""
	c.mu.Unlock()
}

func (c *Client) logf(format string, args ...any) {
	if c.opts.Logf != nil {
		c.opts.Logf(format, args...)
	}
}

// do runs call against servers until one answers, or ctx ends.
func (c *Client) do(ctx context.Context, call func(context.Context, kvv1.KVServiceClient) error) error {
	backoff := 10 * time.Millisecond
	var last error
	for {
		addr := c.target()
		kc, err := c.conn(addr)
		if err != nil {
			return err
		}
		actx, cancel := context.WithTimeout(ctx, c.opts.AttemptTimeout)
		err = call(actx, kc)
		cancel()
		if err == nil {
			c.setLeader(addr)
			return nil
		}
		if ctx.Err() != nil {
			if last == nil {
				last = err
			}
			return fmt.Errorf("%w (last error: %v)", ctx.Err(), last)
		}
		last = err

		st := status.Convert(err)
		retryNow := false
		switch st.Code() {
		case codes.FailedPrecondition:
			hint := ""
			for _, d := range st.Details() {
				if nl, ok := d.(*kvv1.NotLeader); ok {
					hint = nl.GetLeaderAddr()
				}
			}
			if hint == "" {
				return err
			}
			c.logf("%s is not the leader; trying the leader at %s", addr, hint)
			c.setLeader(hint)
			retryNow = hint != addr
		case codes.Unavailable, codes.DeadlineExceeded, codes.Canceled:
			c.logf("%s: %s; trying another server", addr, st.Message())
			c.forget(addr)
		default:
			return err
		}
		if retryNow {
			continue
		}
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
			return fmt.Errorf("%w (last error: %v)", ctx.Err(), last)
		}
		backoff = min(backoff*2, 200*time.Millisecond)
	}
}

// write sends one write with the next sequence number of the session,
// retrying it until it is answered.
func (c *Client) write(ctx context.Context, call func(context.Context, kvv1.KVServiceClient, *kvv1.Session) error) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	c.seq++
	sess := &kvv1.Session{ClientId: c.clientID, Seq: c.seq}
	err := c.do(ctx, func(ctx context.Context, kc kvv1.KVServiceClient) error { return call(ctx, kc, sess) })
	if err != nil {
		// The write may or may not have executed. Start a new session, so
		// the next write never depends on this one's fate.
		c.clientID, c.seq = newClientID(), 0
	}
	return err
}

// Put sets key to value.
func (c *Client) Put(ctx context.Context, key string, value []byte) (*kvv1.PutResponse, error) {
	var resp *kvv1.PutResponse
	err := c.write(ctx, func(ctx context.Context, kc kvv1.KVServiceClient, s *kvv1.Session) (err error) {
		resp, err = kc.Put(ctx, &kvv1.PutRequest{Session: s, Key: key, Value: value})
		return err
	})
	return resp, err
}

// Delete removes key.
func (c *Client) Delete(ctx context.Context, key string) (*kvv1.DeleteResponse, error) {
	var resp *kvv1.DeleteResponse
	err := c.write(ctx, func(ctx context.Context, kc kvv1.KVServiceClient, s *kvv1.Session) (err error) {
		resp, err = kc.Delete(ctx, &kvv1.DeleteRequest{Session: s, Key: key})
		return err
	})
	return resp, err
}

// CompareAndSwap sets key to value if it currently holds expected, or,
// with expected nil, if it does not exist.
func (c *Client) CompareAndSwap(ctx context.Context, key string, expected, value []byte) (*kvv1.CompareAndSwapResponse, error) {
	var resp *kvv1.CompareAndSwapResponse
	err := c.write(ctx, func(ctx context.Context, kc kvv1.KVServiceClient, s *kvv1.Session) (err error) {
		resp, err = kc.CompareAndSwap(ctx, &kvv1.CompareAndSwapRequest{
			Session: s, Key: key, Expected: expected, ExpectAbsent: expected == nil, Value: value,
		})
		return err
	})
	return resp, err
}

// Get reads key with a linearizable read on the leader.
func (c *Client) Get(ctx context.Context, key string) (*kvv1.GetResponse, error) {
	var resp *kvv1.GetResponse
	err := c.do(ctx, func(ctx context.Context, kc kvv1.KVServiceClient) (err error) {
		resp, err = kc.Get(ctx, &kvv1.GetRequest{Key: key, Consistency: kvv1.Consistency_CONSISTENCY_LINEARIZABLE})
		return err
	})
	return resp, err
}

// GetStale reads key from the server at addr's local state, which may be
// behind the leader. It does not retry elsewhere.
func (c *Client) GetStale(ctx context.Context, addr, key string) (*kvv1.GetResponse, error) {
	kc, err := c.conn(addr)
	if err != nil {
		return nil, err
	}
	return kc.Get(ctx, &kvv1.GetRequest{Key: key, Consistency: kvv1.Consistency_CONSISTENCY_STALE})
}
