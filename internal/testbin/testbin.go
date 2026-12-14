// Package testbin helps tests that run real `raftscope` processes: it
// builds the binary once per test binary, reserves free ports and collects
// the processes' output, watching it for data races and panics.
package testbin

import (
	"bufio"
	"bytes"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
)

var (
	buildOnce sync.Once
	buildDir  string
	exePath   string
	buildErr  error
)

// Raftscope builds cmd/raftscope once per test binary, with the race
// detector when the tests have it, and returns its path. Call Cleanup
// from TestMain to delete it afterwards.
func Raftscope(t testing.TB) string {
	t.Helper()
	buildOnce.Do(func() {
		buildDir, buildErr = os.MkdirTemp("", "raftscope-bin-")
		if buildErr != nil {
			return
		}
		exe := filepath.Join(buildDir, "raftscope")
		if runtime.GOOS == "windows" {
			exe += ".exe"
		}
		args := []string{"build", "-o", exe}
		if RaceEnabled {
			args = append(args, "-race")
		}
		args = append(args, "github.com/surya-8143/raftscope/cmd/raftscope")
		out, err := exec.Command(goTool(), args...).CombinedOutput()
		if err != nil {
			buildErr = fmt.Errorf("go %v: %v\n%s", args, err, out)
			return
		}
		exePath = exe
	})
	if buildErr != nil {
		t.Fatal(buildErr)
	}
	return exePath
}

// Cleanup deletes the binary Raftscope built.
func Cleanup() {
	if buildDir != "" {
		os.RemoveAll(buildDir)
	}
}

func goTool() string {
	if p, err := exec.LookPath("go"); err == nil {
		return p
	}
	if root := os.Getenv("GOROOT"); root != "" {
		return filepath.Join(root, "bin", "go")
	}
	return "go"
}

// Ports are probed and reserved under a lock, so that tests in parallel
// never pick the same ones.
var (
	portMu   sync.Mutex
	portUsed = map[int]bool{}
)

// ReservePorts finds n free consecutive ports and returns the first. They
// stay reserved, for this test binary, until the test ends.
//
// The ports lie below the system's ephemeral range: a port in it may be
// handed to an outgoing connection while its node is down, and the node
// then cannot listen on it again when it restarts.
func ReservePorts(t testing.TB, n int) int {
	t.Helper()
	portMu.Lock()
	defer portMu.Unlock()
	lo, hi := 20000, min(ephemeralStart(), 45000)-n
	if hi-lo < 1000 {
		lo, hi = 10000, ephemeralStart()-n
	}
	if hi-lo < 1000 { // an unusual setup: take our chances
		lo, hi = 20000, 45000-n
	}
	for range 500 {
		base := lo + rand.IntN(hi-lo)
		ok := true
		for p := base; p < base+n && ok; p++ {
			if portUsed[p] {
				ok = false
				break
			}
			lis, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", p))
			if err != nil {
				ok = false
				break
			}
			lis.Close()
		}
		if !ok {
			continue
		}
		for p := base; p < base+n; p++ {
			portUsed[p] = true
		}
		t.Cleanup(func() {
			portMu.Lock()
			defer portMu.Unlock()
			for p := base; p < base+n; p++ {
				delete(portUsed, p)
			}
		})
		return base
	}
	t.Fatalf("no %d free consecutive ports", n)
	return 0
}

// ephemeralStart is the first port the system hands out to outgoing
// connections: Linux says so in /proc; Windows, macOS and the BSDs use
// 49152 by default.
func ephemeralStart() int {
	if b, err := os.ReadFile("/proc/sys/net/ipv4/ip_local_port_range"); err == nil {
		var lo, hi int
		if _, err := fmt.Sscan(string(b), &lo, &hi); err == nil && lo > 1024 {
			return lo
		}
	}
	return 49152
}

// Output collects processes' output in a file and watches it for signs
// of a bug that a test's own checks cannot see: a data race or a panic.
type Output struct {
	mu     sync.Mutex
	f      *os.File
	alarms []string
}

var alarmMarkers = []string{"WARNING: DATA RACE", "panic:", "fatal error:"}

// NewOutput writes to path; the file is closed when the test ends.
func NewOutput(t testing.TB, path string) *Output {
	t.Helper()
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	o := &Output{f: f}
	t.Cleanup(func() {
		o.mu.Lock()
		defer o.mu.Unlock()
		o.f.Close()
	})
	return o
}

func (o *Output) Write(p []byte) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, line := range strings.Split(string(p), "\n") {
		for _, m := range alarmMarkers {
			if strings.Contains(line, m) && len(o.alarms) < 20 {
				o.alarms = append(o.alarms, strings.TrimSpace(line))
			}
		}
	}
	return o.f.Write(p)
}

// Path is the file the output goes to.
func (o *Output) Path() string { return o.f.Name() }

// Alarms returns the lines that showed a race, a panic or a fatal error.
func (o *Output) Alarms() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return slices.Clone(o.alarms)
}

// Tail returns the last n lines of output.
func (o *Output) Tail(n int) []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	data, err := os.ReadFile(o.f.Name())
	if err != nil {
		return nil
	}
	var lines []string
	sc := bufio.NewScanner(bytes.NewReader(data))
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	for sc.Scan() {
		lines = append(lines, sc.Text())
	}
	return lines[max(0, len(lines)-n):]
}
