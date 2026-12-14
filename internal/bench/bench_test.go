package bench

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/surya-8143/raftscope/internal/kv"
)

// fakeClient answers after a fixed delay; every failEvery-th request fails.
type fakeClient struct {
	delay     time.Duration
	failEvery int64
	n         *atomic.Int64
	reads     *atomic.Int64
}

func (f fakeClient) do(ctx context.Context) error {
	select {
	case <-time.After(f.delay):
	case <-ctx.Done():
		return ctx.Err()
	}
	if f.failEvery > 0 && f.n.Add(1)%f.failEvery == 0 {
		return errors.New("injected failure")
	}
	return nil
}

func (f fakeClient) Put(ctx context.Context, _ string, _ []byte) error { return f.do(ctx) }
func (f fakeClient) Get(ctx context.Context, _ string) error {
	f.reads.Add(1)
	return f.do(ctx)
}
func (f fakeClient) Close() error { return nil }

func TestRun(t *testing.T) {
	var n, reads atomic.Int64
	var samples int
	res, err := Run(context.Background(), Config{
		Clients:   4,
		ReadRatio: 0.5,
		Duration:  time.Second,
		Interval:  200 * time.Millisecond,
		NewClient: func([]string, kv.ClientOptions) (Client, error) {
			return fakeClient{delay: 2 * time.Millisecond, failEvery: 10, n: &n, reads: &reads}, nil
		},
	}, func(Sample) { samples++ })
	if err != nil {
		t.Fatal(err)
	}
	if res.Ops == 0 || res.Errors == 0 {
		t.Fatalf("ops %d, errors %d: want both", res.Ops, res.Errors)
	}
	// One request in ten fails.
	if total := res.Ops + res.Errors; res.Errors < total/20 || res.Errors > total/5 {
		t.Errorf("%d errors of %d requests, want about a tenth", res.Errors, total)
	}
	if res.Reads.Count == 0 || res.Writes.Count == 0 || res.Reads.Count+res.Writes.Count != res.Ops {
		t.Errorf("reads %d + writes %d != ops %d", res.Reads.Count, res.Writes.Count, res.Ops)
	}
	// The bounds are loose: a busy CI machine delays timers and drops
	// ticker ticks. What matters here is the bookkeeping.
	if res.All.P50 < 2 || res.All.P50 > 500 {
		t.Errorf("median latency %.2f ms, want about 2 ms", res.All.P50)
	}
	if samples < 2 || samples != len(res.Samples) {
		t.Errorf("%d samples reported, %d kept, want about 5", samples, len(res.Samples))
	}
	var sum int64
	for _, s := range res.Samples {
		sum += s.Ops
	}
	if sum != res.Ops {
		t.Errorf("samples add up to %d ops, the total is %d", sum, res.Ops)
	}
	if res.Throughput <= 0 || res.Seconds < 0.9 {
		t.Errorf("throughput %.0f over %.2fs", res.Throughput, res.Seconds)
	}
}

func TestConfigErrors(t *testing.T) {
	if _, err := Run(context.Background(), Config{}, nil); err == nil {
		t.Error("no endpoints: want an error")
	}
	if _, err := Run(context.Background(), Config{Endpoints: []string{"x"}, ReadRatio: 2}, nil); err == nil {
		t.Error("read ratio 2: want an error")
	}
}
