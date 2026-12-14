package main

import (
	"bufio"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/surya-8143/raftscope/internal/gateway"
	"github.com/surya-8143/raftscope/internal/node"
	"github.com/surya-8143/raftscope/internal/raft"
	"github.com/surya-8143/raftscope/internal/supervisor"
)

func newClusterCmd() *cobra.Command {
	var (
		nodes         int
		host          string
		basePort      int
		dataDir       string
		fresh         bool
		tick          time.Duration
		snapshotEvery uint64
		logLevel      string
		gf            gatewayFlags
	)
	cmd := &cobra.Command{
		Use:   "cluster",
		Short: "Run a local cluster: N node processes, the gateway and the dashboard",
		Long: `Starts one "raftscope node" process per server on consecutive ports, and
the gateway with the dashboard at http://localhost:8080 (--http). It prints
the nodes' logs. While it runs, type commands on its input:

  kill <id>              kill a node's process (a crash)
  start <id>             start a stopped node again
  status                 show each node's process, role, term and commit index
  add                    start a new node and add it (learner, then voter)
  remove <id>            remove a node from the configuration and stop it
  transfer <id>          hand leadership to another voter
  isolate <id>           cut a node off from all others (link rules)
  heal                   undo every isolate
  prevote on|off         toggle PreVote on every node
  checkquorum on|off     toggle CheckQuorum on every node
  slow <1-100>           slow every node's clock down (1 is normal speed)
  quit                   stop everything (Ctrl+C does the same)`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if fresh {
				if err := os.RemoveAll(dataDir); err != nil {
					return err
				}
			}
			sup, err := supervisor.New(supervisor.Options{
				Nodes: nodes, Host: host, BasePort: basePort, DataDir: dataDir,
				NodeArgs: []string{
					"--tick", tick.String(),
					"--snapshot-every", fmt.Sprint(snapshotEvery),
					"--log-level", logLevel,
				},
			})
			if err != nil {
				return err
			}
			for _, id := range sup.IDs() {
				if err := sup.Start(id); err != nil {
					sup.StopAll(0)
					return err
				}
			}
			printStatus(sup)
			var endpoints []string
			for _, id := range sup.IDs() {
				endpoints = append(endpoints, sup.Peers()[id])
			}
			sup.Printf("try: raftscope kv put hello world --endpoints %s", strings.Join(endpoints, ","))
			if gf.http != "" {
				stopGateway, err := startGateway(gf.options(gateway.Supervised(sup)), gf.http, sup.Printf)
				if err != nil {
					sup.StopAll(0)
					return err
				}
				defer stopGateway()
			}

			sig := make(chan os.Signal, 1)
			signal.Notify(sig, stopSignals...)
			quit := make(chan struct{})
			var adm admins
			defer adm.close()
			go readCommands(sup, &adm, quit)
			// On Ctrl+C the console interrupts the nodes too, and they stop on
			// their own; on "quit" they are killed. Both are safe, as each
			// node has made everything it acknowledged durable.
			grace := time.Duration(0)
			select {
			case <-sig:
				grace = 3 * time.Second
			case <-quit:
			}
			sup.Printf("stopping all nodes")
			sup.StopAll(grace)
			return nil
		},
	}
	f := cmd.Flags()
	f.IntVar(&nodes, "nodes", 5, "number of nodes")
	f.StringVar(&host, "host", "127.0.0.1", "address the nodes listen on")
	f.IntVar(&basePort, "base-port", 9001, "port of node 1; node i uses base-port+i-1")
	f.StringVar(&dataDir, "data-dir", "data", "directory holding one data directory per node")
	f.BoolVar(&fresh, "fresh", false, "delete the data directory first")
	f.DurationVar(&tick, "tick", node.DefaultTickInterval, "length of one Raft clock tick")
	// Snapshots every 1000 entries, not the node's default, so that
	// compaction shows up in the dashboard after a short while.
	f.Uint64Var(&snapshotEvery, "snapshot-every", 1000, "applied entries between snapshots")
	f.StringVar(&logLevel, "log-level", "info", "node log level: debug, info, warn or error")
	gf.register(cmd)
	return cmd
}

func printStatus(sup *supervisor.Supervisor) {
	peers := sup.Peers()
	for _, id := range sup.IDs() {
		pid := "stopped"
		if p := sup.PID(id); p != 0 {
			pid = fmt.Sprintf("pid %d", p)
		}
		sup.Printf("%v  %-15s  %-10s  data %s", id, peers[id], pid, sup.DataDir(id))
	}
}

// printRoles shows what each running node reports about itself.
func printRoles(sup *supervisor.Supervisor, adm *admins) {
	st := adm.statuses(sup)
	for _, id := range sup.IDs() {
		s, ok := st[id]
		if !ok {
			continue
		}
		role := strings.ToLower(strings.TrimPrefix(s.Role.String(), "ROLE_"))
		sup.Printf("%v  %-13s term %-4d commit %-7d voters %v learners %v prevote %v checkquorum %v speed 1/%dx",
			id, role, s.Term, s.Commit, s.Voters, s.Learners, s.PreVote, s.CheckQuorum, s.TimeDilation)
	}
}

func readCommands(sup *supervisor.Supervisor, adm *admins, quit chan<- struct{}) {
	sc := bufio.NewScanner(os.Stdin)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) == 0 {
			continue
		}
		switch cmd := strings.ToLower(fields[0]); cmd {
		case "kill", "start":
			if len(fields) != 2 {
				sup.Printf("usage: %s <id>", cmd)
				continue
			}
			n, err := strconv.ParseUint(strings.TrimPrefix(fields[1], "n"), 10, 64)
			if err != nil {
				sup.Printf("bad node ID %q", fields[1])
				continue
			}
			id := raft.NodeID(n)
			if cmd == "kill" {
				err = sup.Kill(id)
			} else {
				err = sup.Start(id)
			}
			if err != nil {
				sup.Printf("%v", err)
			}
		case "status":
			printStatus(sup)
			printRoles(sup, adm)
		case "quit", "exit":
			close(quit)
			return
		default:
			if !adminCommand(sup, adm, fields) {
				sup.Printf("commands: kill <id>, start <id>, status, add, remove <id>, transfer <id>, isolate <id>, heal, prevote on|off, checkquorum on|off, slow <n>, quit")
			}
		}
	}
}
