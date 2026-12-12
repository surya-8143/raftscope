package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/spf13/cobra"

	kvv1 "github.com/surya-8143/raftscope/gen/kv/v1"
	"github.com/surya-8143/raftscope/internal/kv"
)

const defaultEndpoints = "127.0.0.1:9001,127.0.0.1:9002,127.0.0.1:9003,127.0.0.1:9004,127.0.0.1:9005"

// errNotFound makes the command exit with status 1 without extra noise.
var errNotFound = errors.New("key not found")

func newKVCmd() *cobra.Command {
	var (
		endpoints string
		timeout   time.Duration
		verbose   bool
	)
	cmd := &cobra.Command{
		Use:   "kv",
		Short: "Key-value client: put | get | del | cas",
		Long: `Talks to a RaftScope cluster. The client finds the leader on its own and
retries through leader changes and crashed nodes until --timeout; writes
are sent with a session, so a retried write still executes exactly once.`,
	}
	pf := cmd.PersistentFlags()
	pf.StringVar(&endpoints, "endpoints", defaultEndpoints, "cluster nodes, comma separated")
	pf.DurationVar(&timeout, "timeout", 10*time.Second, "give up after this long, retries included")
	pf.BoolVarP(&verbose, "verbose", "v", false, "show every retry")

	withClient := func(run func(ctx context.Context, cl *kv.Client, args []string) error) func(*cobra.Command, []string) error {
		return func(cmd *cobra.Command, args []string) error {
			opts := kv.ClientOptions{}
			if verbose {
				opts.Logf = func(format string, a ...any) { fmt.Fprintf(os.Stderr, "retry: "+format+"\n", a...) }
			}
			var eps []string
			for e := range strings.SplitSeq(endpoints, ",") {
				if e = strings.TrimSpace(e); e != "" {
					eps = append(eps, e)
				}
			}
			cl, err := kv.NewClient(eps, opts)
			if err != nil {
				return err
			}
			defer cl.Close()
			ctx, cancel := context.WithTimeout(cmd.Context(), timeout)
			defer cancel()
			return run(ctx, cl, args)
		}
	}
	served := func(h *kvv1.ResponseHeader) string {
		return fmt.Sprintf("(n%d, term %d, index %d)", h.GetNodeId(), h.GetTerm(), h.GetIndex())
	}

	var staleFrom string
	get := &cobra.Command{
		Use:   "get <key>",
		Short: "Print a key's value (linearizable unless --stale-from is given)",
		Args:  cobra.ExactArgs(1),
		RunE: withClient(func(ctx context.Context, cl *kv.Client, args []string) error {
			var resp *kvv1.GetResponse
			var err error
			if staleFrom != "" {
				resp, err = cl.GetStale(ctx, staleFrom, args[0])
			} else {
				resp, err = cl.Get(ctx, args[0])
			}
			if err != nil {
				return err
			}
			if verbose {
				fmt.Fprintln(os.Stderr, "served by", served(resp.GetHeader()))
			}
			if !resp.GetFound() {
				return errNotFound
			}
			fmt.Println(string(resp.GetValue()))
			return nil
		}),
	}
	get.Flags().StringVar(&staleFrom, "stale-from", "", "read this node's local state instead (may be stale)")

	put := &cobra.Command{
		Use:   "put <key> <value>",
		Short: "Set a key",
		Args:  cobra.ExactArgs(2),
		RunE: withClient(func(ctx context.Context, cl *kv.Client, args []string) error {
			resp, err := cl.Put(ctx, args[0], []byte(args[1]))
			if err != nil {
				return err
			}
			fmt.Println("OK", served(resp.GetHeader()))
			return nil
		}),
	}

	del := &cobra.Command{
		Use:   "del <key>",
		Short: "Delete a key",
		Args:  cobra.ExactArgs(1),
		RunE: withClient(func(ctx context.Context, cl *kv.Client, args []string) error {
			resp, err := cl.Delete(ctx, args[0])
			if err != nil {
				return err
			}
			if !resp.GetDeleted() {
				fmt.Println("not found", served(resp.GetHeader()))
				return errNotFound
			}
			fmt.Println("deleted", served(resp.GetHeader()))
			return nil
		}),
	}

	var absent bool
	cas := &cobra.Command{
		Use:   "cas <key> <expected> <new>",
		Short: "Set a key to <new> only if it holds <expected> (or, with --absent, does not exist)",
		Example: `  raftscope kv cas counter 1 2
  raftscope kv cas lock --absent me`,
		Args: func(cmd *cobra.Command, args []string) error {
			if absent {
				return cobra.ExactArgs(2)(cmd, args)
			}
			return cobra.ExactArgs(3)(cmd, args)
		},
		RunE: withClient(func(ctx context.Context, cl *kv.Client, args []string) error {
			key, expected, value := args[0], []byte(nil), []byte(args[len(args)-1])
			if !absent {
				expected = []byte(args[1])
			}
			resp, err := cl.CompareAndSwap(ctx, key, expected, value)
			if err != nil {
				return err
			}
			if resp.GetSwapped() {
				fmt.Println("swapped", served(resp.GetHeader()))
				return nil
			}
			if resp.GetFound() {
				fmt.Printf("not swapped: current value is %q %s\n", resp.GetCurrent(), served(resp.GetHeader()))
			} else {
				fmt.Println("not swapped: key does not exist", served(resp.GetHeader()))
			}
			return errors.New("compare failed")
		}),
	}
	cas.Flags().BoolVar(&absent, "absent", false, "swap only if the key does not exist")

	cmd.AddCommand(get, put, del, cas)
	return cmd
}
