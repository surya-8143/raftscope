package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"github.com/surya-8143/raftscope/internal/bench"
	"github.com/surya-8143/raftscope/internal/kv"
	"github.com/surya-8143/raftscope/internal/supervisor"
)

func newBenchCmd() *cobra.Command {
	var (
		endpoints string
		local     int
		basePort  int
		dataDir   string
		nodeArgs  string
		nodeExe   string
		cfg       bench.Config
		duration  time.Duration
		warmup    time.Duration
		jsonOut   string
		samples   bool
		label     string
	)
	cmd := &cobra.Command{
		Use:   "bench",
		Short: "Closed-loop benchmark against a cluster",
		Long: `Runs closed-loop clients against a cluster: each client sends a request,
waits for the answer, then sends the next. Reads are linearizable
(ReadIndex) and writes go through the log. Latencies are recorded in HDR
histograms.

By default it targets the nodes in --endpoints. With --local N it starts a
fresh N-node cluster of its own in a temporary directory (node flags can be
passed with --node-args), runs the benchmark and removes the cluster again,
so that a result can be reproduced with one command:

  raftscope bench --local 5 --clients 64 --duration 20s
  raftscope bench --local 5 --node-args "--max-inflight=1 --batch-proposals=false"

A warmup (--warmup) runs first and is not counted: it waits out the first
election and opens every connection.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx, stop := signal.NotifyContext(cmd.Context(), stopSignals...)
			defer stop()
			out := cmd.OutOrStdout()

			eps := splitList(endpoints)
			probeDir := os.TempDir() // where the fsync probe writes
			if local > 0 {
				dir := dataDir
				if dir == "" {
					tmp, err := os.MkdirTemp("", "raftscope-bench-")
					if err != nil {
						return err
					}
					defer os.RemoveAll(tmp)
					dir = tmp
				} else if err := os.RemoveAll(dir); err != nil {
					return err
				}
				probeDir = dir // the nodes' disk
				args := append([]string{"--log-level", "warn"}, strings.Fields(nodeArgs)...)
				sup, err := supervisor.New(supervisor.Options{
					Nodes: local, BasePort: basePort, DataDir: filepath.Clean(dir),
					NodeArgs: args, Out: cmd.ErrOrStderr(), Exe: nodeExe,
				})
				if err != nil {
					return err
				}
				defer sup.StopAll(0)
				eps = nil
				for _, id := range sup.IDs() {
					if err := sup.Start(id); err != nil {
						return err
					}
					eps = append(eps, sup.Peers()[id])
				}
				fmt.Fprintf(out, "started %d local nodes on %s (node flags: %s)\n", local, strings.Join(eps, ","), strings.Join(args, " "))
			} else if nodeArgs != "" {
				return errors.New("--node-args needs --local")
			}
			if len(eps) == 0 {
				return errors.New("no endpoints")
			}
			cfg.Endpoints = eps
			cfg.Duration = duration

			if warmup > 0 {
				if err := waitForLeader(ctx, eps, 30*time.Second); err != nil {
					return err
				}
				w := cfg
				w.Duration = warmup
				if _, err := bench.Run(ctx, w, nil); err != nil {
					return fmt.Errorf("warmup: %w", err)
				}
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			// The disk sets the pace of every write: record how fast fsync
			// is right now, next to the result.
			fs, err := probeFsync(probeDir, 200)
			if err != nil {
				return fmt.Errorf("fsync probe: %w", err)
			}
			fmt.Fprintf(out, "fsync now: p50 %.2f ms, p99 %.2f ms (200 fsyncs of 256 bytes)\n", fs.P50, fs.P99)
			fmt.Fprintf(out, "running %v: %d clients, %.0f%% reads, %d-byte values, %d keys\n",
				duration, cfg.Clients, cfg.ReadRatio*100, cfg.ValueSize, cfg.Keys)
			res, err := bench.Run(ctx, cfg, func(s bench.Sample) {
				if samples {
					fmt.Fprintf(out, "  %6.1fs  %8.0f ops/s  p50 %6.2f ms  p99 %7.2f ms  errors %d\n",
						s.Elapsed, s.Throughput, s.Latency.P50, s.Latency.P99, s.Errors)
				}
			})
			if err != nil {
				return err
			}
			after, err := probeFsync(probeDir, 200)
			if err != nil {
				return fmt.Errorf("fsync probe: %w", err)
			}
			printResult(out, res)
			fmt.Fprintf(out, "\nfsync after the run: p50 %.2f ms, p99 %.2f ms\n", after.P50, after.P99)
			if jsonOut != "" {
				rep := benchReport{
					Label: label, Machine: machineInfo(), Nodes: len(eps), Local: local > 0,
					NodeArgs: strings.Fields(nodeArgs), Warmup: warmup.Seconds(),
					Duration: duration.Seconds(), FsyncBefore: fs, FsyncAfter: after, Result: res,
				}
				data, err := json.MarshalIndent(rep, "", "  ")
				if err != nil {
					return err
				}
				if err := os.WriteFile(jsonOut, append(data, '\n'), 0o644); err != nil {
					return err
				}
				fmt.Fprintf(out, "wrote %s\n", jsonOut)
			}
			return nil
		},
	}
	f := cmd.Flags()
	f.StringVar(&endpoints, "endpoints", defaultEndpoints, "cluster nodes, comma separated (ignored with --local)")
	f.IntVar(&local, "local", 0, "start a fresh local cluster of this many nodes for the run")
	f.IntVar(&basePort, "base-port", 9101, "with --local: port of node 1")
	f.StringVar(&dataDir, "data-dir", "", "with --local: data directory, wiped first (default: a temporary directory)")
	f.StringVar(&nodeArgs, "node-args", "", "with --local: extra flags for every node, space separated")
	f.StringVar(&nodeExe, "node-exe", "", "with --local: run the nodes from this raftscope binary (default: this one), e.g. an older build to compare")
	f.IntVar(&cfg.Clients, "clients", 16, "concurrent closed-loop clients")
	f.Float64Var(&cfg.ReadRatio, "read-ratio", 0.5, "fraction of requests that are linearizable reads")
	f.IntVar(&cfg.ValueSize, "value-size", 64, "bytes per written value")
	f.IntVar(&cfg.Keys, "keys", 1000, "distinct keys")
	f.DurationVar(&duration, "duration", 20*time.Second, "length of the measured run")
	f.DurationVar(&warmup, "warmup", 3*time.Second, "unmeasured run before the measured one")
	f.DurationVar(&cfg.Interval, "interval", 500*time.Millisecond, "length of one sample")
	f.BoolVar(&samples, "samples", false, "print every sample")
	f.StringVar(&jsonOut, "json", "", "also write the result as JSON to this file")
	f.StringVar(&label, "label", "", "a name for the run, kept in the JSON")
	return cmd
}

// benchReport is what --json writes.
type benchReport struct {
	Label    string            `json:"label,omitempty"`
	Machine  map[string]string `json:"machine"`
	Nodes    int               `json:"nodes"`
	Local    bool              `json:"local"`
	NodeArgs []string          `json:"node_args,omitempty"`
	Warmup   float64           `json:"warmup_s"`
	Duration float64           `json:"duration_s"`
	// The fsync latency right before and right after the run: on some
	// machines it changes by itself (power states), and a run is only
	// comparable to runs made at the same disk speed.
	FsyncBefore fsyncProbe   `json:"fsync_before"`
	FsyncAfter  fsyncProbe   `json:"fsync_after"`
	Result      bench.Result `json:"result"`
}

// machineInfo describes the machine in general terms only (no host name).
func machineInfo() map[string]string {
	return map[string]string{
		"os":   runtime.GOOS + "/" + runtime.GOARCH,
		"cpus": fmt.Sprint(runtime.NumCPU()),
		"go":   runtime.Version(),
		"time": time.Now().UTC().Format(time.RFC3339),
	}
}

func printResult(w io.Writer, r bench.Result) {
	fmt.Fprintf(w, "\n%d ops in %.1fs: %.0f ops/s, %d errors\n\n", r.Ops, r.Seconds, r.Throughput, r.Errors)
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', tabwriter.AlignRight)
	fmt.Fprintln(tw, "\tcount\tmean\tp50\tp90\tp95\tp99\tp99.9\tmax\t")
	row := func(name string, l bench.Latency) {
		if l.Count == 0 {
			return
		}
		fmt.Fprintf(tw, "%s\t%d\t%.2f\t%.2f\t%.2f\t%.2f\t%.2f\t%.2f\t%.2f\t\n",
			name, l.Count, l.Mean, l.P50, l.P90, l.P95, l.P99, l.P999, l.Max)
	}
	row("all (ms)", r.All)
	row("reads", r.Reads)
	row("writes", r.Writes)
	tw.Flush()
}

// fsyncProbe is the latency of fsync measured just before a run.
type fsyncProbe struct {
	P50 float64 `json:"p50_ms"`
	P99 float64 `json:"p99_ms"`
}

// probeFsync appends 256 bytes and fsyncs, n times, in a scratch file in
// dir, and reports the latency of the fsyncs.
func probeFsync(dir string, n int) (fsyncProbe, error) {
	f, err := os.CreateTemp(dir, "fsync-probe-")
	if err != nil {
		return fsyncProbe{}, err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	buf := make([]byte, 256)
	ds := make([]time.Duration, 0, n)
	for range n {
		if _, err := f.Write(buf); err != nil {
			return fsyncProbe{}, err
		}
		t := time.Now()
		if err := f.Sync(); err != nil {
			return fsyncProbe{}, err
		}
		ds = append(ds, time.Since(t))
	}
	slices.Sort(ds)
	ms := func(q float64) float64 { return float64(ds[int(q*float64(n-1))].Microseconds()) / 1000 }
	return fsyncProbe{P50: ms(0.5), P99: ms(0.99)}, nil
}

func splitList(s string) []string {
	var out []string
	for e := range strings.SplitSeq(s, ",") {
		if e = strings.TrimSpace(e); e != "" {
			out = append(out, e)
		}
	}
	return out
}

// waitForLeader returns once a write goes through, i.e. once the cluster
// has a leader that can commit.
func waitForLeader(ctx context.Context, eps []string, timeout time.Duration) error {
	cl, err := kv.NewClient(eps, kv.ClientOptions{})
	if err != nil {
		return err
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if _, err := cl.Put(ctx, "bench-ready", []byte("1")); err != nil {
		return fmt.Errorf("no leader after %v: %w", timeout, err)
	}
	return nil
}
