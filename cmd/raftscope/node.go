package main

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/surya-8143/raftscope/internal/node"
	"github.com/surya-8143/raftscope/internal/raft"
)

func newNodeCmd() *cobra.Command {
	var (
		id            uint64
		peers         string
		dataDir       string
		listen        string
		tick          time.Duration
		snapshotEvery uint64
		logLevel      string
		noSync        bool
		join          bool
		preVote       bool
		checkQuorum   bool
		dilation      int
		maxInflight   int
		batch         bool
		syncCommit    bool
		inputs        int
	)
	cmd := &cobra.Command{
		Use:   "node",
		Short: "Run a single Raft node",
		Example: `  raftscope node --id 1 --peers 1=127.0.0.1:9001,2=127.0.0.1:9002,3=127.0.0.1:9003 --data-dir data/n1
  raftscope node --id 2 --peers 1=127.0.0.1:9001,2=127.0.0.1:9002,3=127.0.0.1:9003 --data-dir data/n2
  raftscope node --id 3 --peers 1=127.0.0.1:9001,2=127.0.0.1:9002,3=127.0.0.1:9003 --data-dir data/n3`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			peerMap, err := parsePeers(peers)
			if err != nil {
				return err
			}
			self := raft.NodeID(id)
			if _, ok := peerMap[self]; !ok {
				return fmt.Errorf("--id %d is not in --peers", id)
			}
			if dataDir == "" {
				dataDir = "data/" + self.String()
			}
			if listen == "" {
				listen = peerMap[self]
			}
			var level slog.Level
			if err := level.UnmarshalText([]byte(logLevel)); err != nil {
				return fmt.Errorf("--log-level: %w", err)
			}
			logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))

			lis, err := net.Listen("tcp", listen)
			if err != nil {
				return err
			}
			n, err := node.Start(node.Config{
				ID: self, Peers: peerMap, DataDir: dataDir, Join: join,
				TickInterval: tick, SnapshotEvery: snapshotEvery,
				PreVote: preVote, CheckQuorum: checkQuorum, TimeDilation: dilation,
				NoSync: noSync, Logger: logger,
				MaxInflightMsgs: maxInflight, NoProposalBatching: !batch,
				SyncCommit: syncCommit, InputsPerReady: inputs,
				// Admin.Crash kills the process: nothing is flushed or
				// closed, as in a real crash.
				OnCrash: func() { os.Exit(3) },
			}, lis)
			if err != nil {
				lis.Close()
				return err
			}
			sig := make(chan os.Signal, 1)
			signal.Notify(sig, stopSignals...)
			select {
			case <-sig:
				n.Stop()
				return nil
			case <-n.Done():
				return n.Err()
			}
		},
	}
	f := cmd.Flags()
	f.Uint64Var(&id, "id", 0, "this node's ID (1, 2, ...)")
	f.StringVar(&peers, "peers", "", "every node as id=host:port, comma separated, this one included")
	f.StringVar(&dataDir, "data-dir", "", "directory for the WAL and snapshots (default data/n<id>)")
	f.StringVar(&listen, "listen", "", "address to listen on (default: this node's address in --peers)")
	f.DurationVar(&tick, "tick", node.DefaultTickInterval, "length of one Raft clock tick")
	f.Uint64Var(&snapshotEvery, "snapshot-every", node.DefaultSnapshotEvery, "applied entries between snapshots")
	f.StringVar(&logLevel, "log-level", "info", "debug, info, warn or error")
	f.BoolVar(&noSync, "no-sync", false, "skip fsync (faster, but a crash can lose acknowledged writes)")
	f.BoolVar(&join, "join", false, "join a running cluster instead of bootstrapping a new one (first start only); then add it with the leader's Admin.AddNode")
	f.BoolVar(&preVote, "prevote", true, "check that an election can be won before starting it (thesis 9.6)")
	f.BoolVar(&checkQuorum, "checkquorum", true, "step down as leader without contact to a majority (thesis 6.2)")
	f.IntVar(&dilation, "time-dilation", 1, "slow the clock down this many times (1 to 100)")
	// Performance switches; the defaults are the tuned settings, and the
	// flags exist to measure what each one buys (docs/BENCHMARKS.md).
	f.IntVar(&maxInflight, "max-inflight", node.DefaultMaxInflightMsgs, "AppendEntries in flight per follower (pipelining); 1 waits for each answer")
	f.BoolVar(&batch, "batch-proposals", true, "append the writes taken in one loop iteration together, in one AppendEntries per follower")
	f.BoolVar(&syncCommit, "sync-commit", false, "also fsync when only the commit index changed (by default it rides along with the next fsync)")
	f.IntVar(&inputs, "inputs-per-ready", node.DefaultInputsPerReady, "inputs taken before each Ready and its one fsync (group commit); 1 fsyncs after every input")
	cmd.MarkFlagRequired("id")
	cmd.MarkFlagRequired("peers")
	return cmd
}

// parsePeers parses "1=host:port,2=host:port,...".
func parsePeers(s string) (map[raft.NodeID]string, error) {
	peers := map[raft.NodeID]string{}
	for part := range strings.SplitSeq(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		idStr, addr, ok := strings.Cut(part, "=")
		if !ok {
			return nil, fmt.Errorf("--peers: %q is not id=host:port", part)
		}
		id, err := strconv.ParseUint(idStr, 10, 64)
		if err != nil || id == 0 {
			return nil, fmt.Errorf("--peers: bad node ID %q", idStr)
		}
		if _, _, err := net.SplitHostPort(addr); err != nil {
			return nil, fmt.Errorf("--peers: %v: %w", addr, err)
		}
		if _, dup := peers[raft.NodeID(id)]; dup {
			return nil, fmt.Errorf("--peers: node %d listed twice", id)
		}
		peers[raft.NodeID(id)] = addr
	}
	if len(peers) == 0 {
		return nil, errors.New("--peers is empty")
	}
	return peers, nil
}
