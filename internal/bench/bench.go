// Package bench is a closed-loop load generator for a RaftScope cluster:
// each client sends one request, waits for the answer, and sends the next.
// Latencies go into HDR histograms, per sampling interval and overall.
package bench

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/HdrHistogram/hdrhistogram-go"

	"github.com/surya-8143/raftscope/internal/kv"
)

// Config describes a run. Zero fields take the defaults.
type Config struct {
	Endpoints []string `json:"-"`
	// Clients is the number of concurrent closed-loop clients (default 16).
	Clients int `json:"clients"`
	// ReadRatio is the fraction of requests that are linearizable reads;
	// the rest are writes (default 0.5).
	ReadRatio float64 `json:"read_ratio"`
	// ValueSize is the size of each written value in bytes (default 64).
	ValueSize int `json:"value_size"`
	// Keys is the number of distinct keys (default 1000).
	Keys int `json:"keys"`
	// Duration bounds the run; 0 runs until the context ends.
	Duration time.Duration `json:"-"`
	// Interval is the length of one sample (default 500 ms).
	Interval time.Duration `json:"-"`
	// RequestTimeout bounds one request, retries included (default 5 s).
	// A request that runs out of time counts as an error.
	RequestTimeout time.Duration `json:"-"`
	// AttemptTimeout bounds one attempt against one server (default 1 s).
	AttemptTimeout time.Duration `json:"-"`
	// KeyPrefix starts every key (default "bench-").
	KeyPrefix string `json:"key_prefix"`
	// NewClient, if set, replaces kv.NewClient (for tests).
	NewClient func(endpoints []string, opts kv.ClientOptions) (Client, error) `json:"-"`
}

// Client is the part of kv.Client a benchmark uses.
type Client interface {
	Put(ctx context.Context, key string, value []byte) error
	Get(ctx context.Context, key string) error
	Close() error
}

type kvClient struct{ *kv.Client }

func (c kvClient) Put(ctx context.Context, key string, value []byte) error {
	_, err := c.Client.Put(ctx, key, value)
	return err
}

func (c kvClient) Get(ctx context.Context, key string) error {
	_, err := c.Client.Get(ctx, key)
	return err
}

func (c *Config) setDefaults() error {
	if len(c.Endpoints) == 0 && c.NewClient == nil {
		return errors.New("bench: no endpoints")
	}
	if c.Clients <= 0 {
		c.Clients = 16
	}
	if c.ReadRatio < 0 || c.ReadRatio > 1 {
		return fmt.Errorf("bench: read ratio %v is not between 0 and 1", c.ReadRatio)
	}
	if c.ValueSize <= 0 {
		c.ValueSize = 64
	}
	if c.Keys <= 0 {
		c.Keys = 1000
	}
	if c.Interval <= 0 {
		c.Interval = 500 * time.Millisecond
	}
	if c.RequestTimeout <= 0 {
		c.RequestTimeout = 5 * time.Second
	}
	if c.AttemptTimeout <= 0 {
		c.AttemptTimeout = time.Second
	}
	if c.KeyPrefix == "" {
		c.KeyPrefix = "bench-"
	}
	if c.NewClient == nil {
		c.NewClient = func(eps []string, opts kv.ClientOptions) (Client, error) {
			cl, err := kv.NewClient(eps, opts)
			if err != nil {
				return nil, err
			}
			return kvClient{cl}, nil
		}
	}
	return nil
}

// Latency summarizes a latency distribution, in milliseconds.
type Latency struct {
	Count int64   `json:"count"`
	Mean  float64 `json:"mean_ms"`
	P50   float64 `json:"p50_ms"`
	P90   float64 `json:"p90_ms"`
	P95   float64 `json:"p95_ms"`
	P99   float64 `json:"p99_ms"`
	P999  float64 `json:"p999_ms"`
	Max   float64 `json:"max_ms"`
}

// Sample is one interval of a run.
type Sample struct {
	// Elapsed is the end of the interval, in seconds since the start.
	Elapsed float64 `json:"elapsed_s"`
	// UnixMilli is the end of the interval as a wall-clock time.
	UnixMilli  int64   `json:"t"`
	Ops        int64   `json:"ops"`
	Errors     int64   `json:"errors"`
	Throughput float64 `json:"ops_per_s"`
	Latency    Latency `json:"latency"`
}

// Result is the outcome of a whole run.
type Result struct {
	Config     Config    `json:"config"`
	Started    time.Time `json:"started"`
	Seconds    float64   `json:"seconds"`
	Ops        int64     `json:"ops"`
	Errors     int64     `json:"errors"`
	Throughput float64   `json:"ops_per_s"`
	All        Latency   `json:"latency"`
	Reads      Latency   `json:"read_latency"`
	Writes     Latency   `json:"write_latency"`
	Samples    []Sample  `json:"samples"`
}

// Histograms cover 1 µs to 1 minute with three significant digits.
func newHist() *hdrhistogram.Histogram { return hdrhistogram.New(1, 60_000_000, 3) }

func summarize(h *hdrhistogram.Histogram) Latency {
	ms := func(us int64) float64 { return float64(us) / 1000 }
	if h.TotalCount() == 0 {
		return Latency{}
	}
	return Latency{
		Count: h.TotalCount(),
		Mean:  h.Mean() / 1000,
		P50:   ms(h.ValueAtQuantile(50)),
		P90:   ms(h.ValueAtQuantile(90)),
		P95:   ms(h.ValueAtQuantile(95)),
		P99:   ms(h.ValueAtQuantile(99)),
		P999:  ms(h.ValueAtQuantile(99.9)),
		Max:   ms(h.Max()),
	}
}

// recorder collects latencies from every client.
type recorder struct {
	mu                 sync.Mutex
	interval           *hdrhistogram.Histogram
	all, reads, writes *hdrhistogram.Histogram
	intervalErrs, errs int64
}

func (r *recorder) record(d time.Duration, read bool, err error) {
	us := max(d.Microseconds(), 1)
	r.mu.Lock()
	defer r.mu.Unlock()
	if err != nil {
		r.intervalErrs++
		r.errs++
		return
	}
	r.interval.RecordValue(us)
	r.all.RecordValue(us)
	if read {
		r.reads.RecordValue(us)
	} else {
		r.writes.RecordValue(us)
	}
}

// Run runs the benchmark until cfg.Duration passes or ctx ends, calling
// onSample (if set) after each interval. The run counts only answered
// requests as operations; requests that fail or run out of time count as
// errors.
func Run(ctx context.Context, cfg Config, onSample func(Sample)) (Result, error) {
	if err := cfg.setDefaults(); err != nil {
		return Result{}, err
	}
	if cfg.Duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, cfg.Duration)
		defer cancel()
	}
	clients := make([]Client, cfg.Clients)
	for i := range clients {
		cl, err := cfg.NewClient(cfg.Endpoints, kv.ClientOptions{AttemptTimeout: cfg.AttemptTimeout})
		if err != nil {
			for _, c := range clients[:i] {
				c.Close()
			}
			return Result{}, err
		}
		clients[i] = cl
	}
	defer func() {
		for _, c := range clients {
			c.Close()
		}
	}()

	rec := &recorder{interval: newHist(), all: newHist(), reads: newHist(), writes: newHist()}
	value := make([]byte, cfg.ValueSize)
	for i := range value {
		value[i] = 'a' + byte(i%26)
	}
	start := time.Now()
	var wg sync.WaitGroup
	for i, cl := range clients {
		wg.Go(func() {
			rng := rand.New(rand.NewPCG(uint64(start.UnixNano()), uint64(i)))
			for ctx.Err() == nil {
				key := fmt.Sprintf("%s%06d", cfg.KeyPrefix, rng.IntN(cfg.Keys))
				read := rng.Float64() < cfg.ReadRatio
				rctx, cancel := context.WithTimeout(ctx, cfg.RequestTimeout)
				t0 := time.Now()
				var err error
				if read {
					err = cl.Get(rctx, key)
				} else {
					err = cl.Put(rctx, key, value)
				}
				d := time.Since(t0)
				cancel()
				if ctx.Err() != nil && err != nil {
					return // the run ended during this request: it does not count
				}
				rec.record(d, read, err)
			}
		})
	}

	res := Result{Config: cfg, Started: start}
	ticker := time.NewTicker(cfg.Interval)
	defer ticker.Stop()
	last := start
	flush := func(now time.Time) {
		rec.mu.Lock()
		s := Sample{
			Elapsed:   now.Sub(start).Seconds(),
			UnixMilli: now.UnixMilli(),
			Ops:       rec.interval.TotalCount(),
			Errors:    rec.intervalErrs,
			Latency:   summarize(rec.interval),
		}
		rec.interval.Reset()
		rec.intervalErrs = 0
		rec.mu.Unlock()
		if secs := now.Sub(last).Seconds(); secs > 0 {
			s.Throughput = float64(s.Ops) / secs
		}
		last = now
		res.Samples = append(res.Samples, s)
		if onSample != nil {
			onSample(s)
		}
	}
loop:
	for {
		select {
		case now := <-ticker.C:
			flush(now)
		case <-ctx.Done():
			break loop
		}
	}
	wg.Wait()
	end := time.Now()
	// The last, partial interval is reported if it is long enough to mean
	// something or if requests finished in it: the samples always add up
	// to the totals.
	rec.mu.Lock()
	pending := rec.interval.TotalCount() > 0 || rec.intervalErrs > 0
	rec.mu.Unlock()
	if pending || end.Sub(last) > cfg.Interval/10 {
		flush(end)
	}
	res.Seconds = end.Sub(start).Seconds()
	rec.mu.Lock()
	res.Ops, res.Errors = rec.all.TotalCount(), rec.errs
	res.All, res.Reads, res.Writes = summarize(rec.all), summarize(rec.reads), summarize(rec.writes)
	rec.mu.Unlock()
	if res.Seconds > 0 {
		res.Throughput = float64(res.Ops) / res.Seconds
	}
	return res, nil
}
