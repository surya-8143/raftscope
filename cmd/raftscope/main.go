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
		newNodeCmd(),
		newGatewayCmd(),
		newClusterCmd(),
		newKVCmd(),
		newBenchCmd(),
	)
	return root
}
