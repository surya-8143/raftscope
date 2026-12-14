package main

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"time"

	"github.com/spf13/cobra"

	"github.com/surya-8143/raftscope/internal/gateway"
	"github.com/surya-8143/raftscope/internal/gateway/ui"
	"github.com/surya-8143/raftscope/scenarios"
)

// gatewayFlags are the flags `cluster` and `gateway` share.
type gatewayFlags struct {
	http       string
	recordings string
	scenarios  string
}

func (f *gatewayFlags) register(cmd *cobra.Command) {
	fl := cmd.Flags()
	fl.StringVar(&f.http, "http", "127.0.0.1:8080", `address the gateway and dashboard listen on ("" runs no gateway)`)
	fl.StringVar(&f.recordings, "recordings", "recordings", `directory for session recordings ("" records nothing)`)
	fl.StringVar(&f.scenarios, "scenarios", "", "directory of scenario files to play instead of the built-in ones")
}

func (f *gatewayFlags) options(procs gateway.Processes) gateway.Options {
	var sc fs.FS = scenarios.FS
	if f.scenarios != "" {
		sc = os.DirFS(f.scenarios)
	}
	return gateway.Options{
		Procs:         procs,
		RecordingsDir: f.recordings,
		Scenarios:     sc,
		UI:            ui.Handler(),
		Logger:        slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn})),
	}
}

// startGateway serves the gateway on addr until stop is called.
func startGateway(opts gateway.Options, addr string, logf func(string, ...any)) (stop func(), err error) {
	g, err := gateway.New(opts)
	if err != nil {
		return nil, err
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		g.Close()
		return nil, fmt.Errorf("gateway: %w", err)
	}
	srv := &http.Server{Handler: g.Handler(), ReadHeaderTimeout: 10 * time.Second}
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logf("gateway: %v", err)
		}
	}()
	logf("dashboard and API at %s", dashboardURL(ln.Addr()))
	if opts.UI == nil {
		logf("this binary was built without the dashboard (scripts/build.ps1 or `make build` embeds it); the API works")
	}
	return func() {
		// Closing the gateway first ends the WebSocket connections, which
		// Shutdown does not wait for.
		g.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		srv.Shutdown(ctx)
		<-done
	}, nil
}

// dashboardURL names the listening address the way a browser wants it.
func dashboardURL(a net.Addr) string {
	host, port, err := net.SplitHostPort(a.String())
	if err != nil {
		return "http://" + a.String()
	}
	if ip := net.ParseIP(host); ip == nil || ip.IsLoopback() || ip.IsUnspecified() {
		host = "localhost"
	}
	return "http://" + net.JoinHostPort(host, port)
}

func newGatewayCmd() *cobra.Command {
	var (
		gf    gatewayFlags
		peers string
	)
	cmd := &cobra.Command{
		Use:   "gateway",
		Short: "Run the HTTP/WebSocket gateway and dashboard for running nodes",
		Long: `Serves the dashboard, the REST API and the WebSocket stream (docs/API.md)
for nodes that are already running. It does not own their processes: kill
goes through each node's admin API (the node exits), but restart, wipe and
adding nodes need "raftscope cluster", which runs the nodes and the gateway
together.`,
		Example: `  raftscope gateway --peers 1=127.0.0.1:9001,2=127.0.0.1:9002,3=127.0.0.1:9003`,
		Args:    cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			peerMap, err := parsePeers(peers)
			if err != nil {
				return err
			}
			logf := func(format string, args ...any) {
				fmt.Fprintf(os.Stderr, "[gateway] "+format+"\n", args...)
			}
			stop, err := startGateway(gf.options(gateway.Remote(peerMap)), gf.http, logf)
			if err != nil {
				return err
			}
			sig := make(chan os.Signal, 1)
			signal.Notify(sig, stopSignals...)
			<-sig
			logf("stopping")
			stop()
			return nil
		},
	}
	gf.register(cmd)
	cmd.Flags().StringVar(&peers, "peers", "", "every node as id=host:port, comma separated")
	cmd.MarkFlagRequired("peers")
	return cmd
}
