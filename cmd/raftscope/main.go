// Command raftscope is the single binary for the RaftScope project: a Raft
// node, the gateway with the embedded dashboard, a local cluster supervisor,
// a KV client and a benchmark tool.
package main

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"
)

// version is overridden at build time with -ldflags "-X main.version=...".
var version = "dev"

func main() {
	if err := newRootCmd().Execute(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func newRootCmd() *cobra.Command {
	root := &cobra.Command{
		Use:           "raftscope",
		Short:         "A Raft key-value database with a live visual chaos lab",
		Version:       version,
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	root.AddCommand(
		notYet("node", "Run a single Raft node"),
		notYet("gateway", "Run the HTTP/WebSocket gateway and dashboard"),
		notYet("cluster", "Run a local cluster: gateway + N nodes + dashboard"),
		notYet("kv", "Key-value client: put | get | del | cas"),
		notYet("bench", "Closed-loop benchmark against a cluster"),
	)
	return root
}

// notYet builds a placeholder subcommand; each one is replaced as its phase lands.
func notYet(use, short string) *cobra.Command {
	return &cobra.Command{
		Use:   use,
		Short: short,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return fmt.Errorf("%s: not implemented yet", cmd.Name())
		},
	}
}
