// Package supervisor runs a local cluster: one `raftscope node` process per
// server, started, killed and restarted on demand.
package supervisor

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/surya-8143/raftscope/internal/raft"
)

// Options describes the cluster.
type Options struct {
	Nodes    int
	Host     string // default 127.0.0.1
	BasePort int    // node i listens on BasePort+i-1; default 9001
	DataDir  string // node i keeps its data in DataDir/n<i>
	// Exe is the raftscope binary (default: this executable).
	Exe string
	// NodeArgs are extra flags passed to every node.
	NodeArgs []string
	// Out receives the nodes' output, each line prefixed with its node.
	Out io.Writer
}

// Supervisor owns the node processes of a local cluster.
type Supervisor struct {
	opts  Options
	peers map[raft.NodeID]string

	outMu sync.Mutex
	mu    sync.Mutex
	procs map[raft.NodeID]*proc
}

type proc struct {
	cmd    *exec.Cmd
	exited chan struct{}
	err    error
}

// New prepares a supervisor; no process runs until Start.
func New(opts Options) (*Supervisor, error) {
	if opts.Nodes < 1 {
		return nil, errors.New("supervisor: need at least one node")
	}
	if opts.Host == "" {
		opts.Host = "127.0.0.1"
	}
	if opts.BasePort == 0 {
		opts.BasePort = 9001
	}
	if opts.Out == nil {
		opts.Out = os.Stdout
	}
	if opts.Exe == "" {
		exe, err := os.Executable()
		if err != nil {
			return nil, err
		}
		opts.Exe = exe
	}
	s := &Supervisor{opts: opts, peers: map[raft.NodeID]string{}, procs: map[raft.NodeID]*proc{}}
	for i := 1; i <= opts.Nodes; i++ {
		s.peers[raft.NodeID(i)] = fmt.Sprintf("%s:%d", opts.Host, opts.BasePort+i-1)
	}
	return s, nil
}

// Peers returns every node's address.
func (s *Supervisor) Peers() map[raft.NodeID]string { return s.peers }

// IDs returns the node IDs in order.
func (s *Supervisor) IDs() []raft.NodeID {
	ids := make([]raft.NodeID, 0, len(s.peers))
	for id := range s.peers {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// PeerFlag formats the peer list for `raftscope node --peers`.
func (s *Supervisor) PeerFlag() string {
	var parts []string
	for _, id := range s.IDs() {
		parts = append(parts, fmt.Sprintf("%d=%s", id, s.peers[id]))
	}
	return strings.Join(parts, ",")
}

// DataDir returns node id's data directory.
func (s *Supervisor) DataDir(id raft.NodeID) string {
	return filepath.Join(s.opts.DataDir, id.String())
}

// Start launches node id unless it is already running.
func (s *Supervisor) Start(id raft.NodeID) error {
	if _, ok := s.peers[id]; !ok {
		return fmt.Errorf("supervisor: no node %v", id)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if p := s.procs[id]; p != nil && !p.done() {
		return fmt.Errorf("supervisor: %v is already running (pid %d)", id, p.cmd.Process.Pid)
	}
	args := append([]string{"node",
		"--id", fmt.Sprint(uint64(id)),
		"--peers", s.PeerFlag(),
		"--data-dir", s.DataDir(id),
	}, s.opts.NodeArgs...)
	cmd := exec.Command(s.opts.Exe, args...)
	out, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	cmd.Stderr = cmd.Stdout // one stream, in order
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("supervisor: start %v: %w", id, err)
	}
	p := &proc{cmd: cmd, exited: make(chan struct{})}
	s.procs[id] = p
	go func() {
		s.copyLines(id.String(), out)
		p.err = cmd.Wait()
		close(p.exited)
		status := "exited"
		if p.err != nil {
			status = p.err.Error()
		}
		s.printf("supervisor", "%v (pid %d) stopped: %s", id, cmd.Process.Pid, status)
	}()
	return nil
}

func (p *proc) done() bool {
	select {
	case <-p.exited:
		return true
	default:
		return false
	}
}

// Kill stops node id at once, like a crash.
func (s *Supervisor) Kill(id raft.NodeID) error {
	s.mu.Lock()
	p := s.procs[id]
	s.mu.Unlock()
	if p == nil || p.done() {
		return fmt.Errorf("supervisor: %v is not running", id)
	}
	if err := p.cmd.Process.Kill(); err != nil {
		return err
	}
	<-p.exited
	return nil
}

// PID returns node id's process ID, or 0 if it is not running.
func (s *Supervisor) PID(id raft.NodeID) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if p := s.procs[id]; p != nil && !p.done() {
		return p.cmd.Process.Pid
	}
	return 0
}

// StopAll waits up to grace for the nodes to exit (they get Ctrl+C from
// the console along with the supervisor), then kills what is left.
func (s *Supervisor) StopAll(grace time.Duration) {
	s.mu.Lock()
	procs := make([]*proc, 0, len(s.procs))
	for _, p := range s.procs {
		procs = append(procs, p)
	}
	s.mu.Unlock()
	// A context's Done channel stays closed once the grace period is over,
	// so every remaining process sees it (a time.After value is received
	// only once).
	ctx, cancel := context.WithTimeout(context.Background(), grace)
	defer cancel()
	for _, p := range procs {
		select {
		case <-p.exited:
		case <-ctx.Done():
			p.cmd.Process.Kill()
			<-p.exited
		}
	}
}

func (s *Supervisor) copyLines(prefix string, r io.Reader) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	for sc.Scan() {
		s.printf(prefix, "%s", sc.Text())
	}
}

func (s *Supervisor) printf(prefix, format string, args ...any) {
	s.outMu.Lock()
	defer s.outMu.Unlock()
	fmt.Fprintf(s.opts.Out, "[%s] %s\n", prefix, fmt.Sprintf(format, args...))
}

// Printf writes a supervisor line to the output.
func (s *Supervisor) Printf(format string, args ...any) { s.printf("supervisor", format, args...) }
