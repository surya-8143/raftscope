package gateway

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

// recordStatusEvery thins out status snapshots in recordings: one a second
// is enough to seek, and events fill in between.
const recordStatusEvery = time.Second

// RecordingInfo describes one recording.
type RecordingInfo struct {
	Name     string    `json:"name"`
	Bytes    int64     `json:"bytes"`
	Modified time.Time `json:"modified"`
	// Current: the gateway is still writing it.
	Current bool `json:"current"`
}

// recorder writes the session to NDJSON files: one Message per line, the
// same messages the WebSocket carries, starting with a hello that holds
// the full state.
type recorder struct {
	dir      string
	maxBytes int64
	hello    func() Message

	mu         sync.Mutex
	f          *os.File
	w          *bufio.Writer
	name       string
	size       int64
	full       bool
	lastStatus time.Time
	lastFlush  time.Time
}

func newRecorder(dir string, maxBytes int64, hello func() Message) *recorder {
	return &recorder{dir: dir, maxBytes: maxBytes, hello: hello}
}

// start closes the current recording, if any, and starts a new one.
func (r *recorder) start() (string, error) {
	if err := os.MkdirAll(r.dir, 0o755); err != nil {
		return "", err
	}
	hello := r.hello()
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closeLocked()
	base := "session-" + time.Now().Format("20060102-150405")
	name := base + ".ndjson"
	for i := 2; ; i++ {
		if _, err := os.Stat(filepath.Join(r.dir, name)); errors.Is(err, os.ErrNotExist) {
			break
		}
		name = fmt.Sprintf("%s-%d.ndjson", base, i)
	}
	f, err := os.Create(filepath.Join(r.dir, name))
	if err != nil {
		return "", err
	}
	r.f, r.w, r.name, r.size, r.full = f, bufio.NewWriterSize(f, 64<<10), name, 0, false
	r.lastStatus, r.lastFlush = time.Time{}, time.Now()
	hello.Recording = name
	if data, err := marshalLine(hello); err == nil {
		r.writeLocked(MsgHello, data)
	}
	return name, nil
}

// write appends one message, unless it is a status snapshot too soon after
// the last one or the recording is full.
func (r *recorder) write(typ string, data []byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.w == nil || r.full {
		return
	}
	now := time.Now()
	if typ == MsgStatus {
		if now.Sub(r.lastStatus) < recordStatusEvery {
			return
		}
		r.lastStatus = now
	}
	r.writeLocked(typ, data)
	if now.Sub(r.lastFlush) > time.Second {
		r.w.Flush()
		r.lastFlush = now
	}
}

func (r *recorder) writeLocked(_ string, data []byte) {
	if r.size+int64(len(data))+1 > r.maxBytes {
		r.full = true
		note, _ := marshalLine(Message{Type: MsgError, Error: fmt.Sprintf("recording stopped at its size limit of %d bytes", r.maxBytes)})
		r.w.Write(note)
		r.w.WriteByte('\n')
		r.w.Flush()
		return
	}
	r.w.Write(data)
	r.w.WriteByte('\n')
	r.size += int64(len(data)) + 1
}

func (r *recorder) closeLocked() {
	if r.f == nil {
		return
	}
	r.w.Flush()
	r.f.Close()
	r.f, r.w, r.name = nil, nil, ""
}

func (r *recorder) close() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closeLocked()
}

func (r *recorder) current() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.name
}

// flush writes what is buffered, so that a download is complete.
func (r *recorder) flush() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.w != nil {
		r.w.Flush()
	}
}

func (r *recorder) list() ([]RecordingInfo, error) {
	r.flush()
	entries, err := os.ReadDir(r.dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return []RecordingInfo{}, nil
		}
		return nil, err
	}
	r.mu.Lock()
	cur, curSize := r.name, r.size
	r.mu.Unlock()
	out := []RecordingInfo{}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".ndjson") {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue
		}
		ri := RecordingInfo{Name: e.Name(), Bytes: info.Size(), Modified: info.ModTime(), Current: e.Name() == cur}
		if ri.Current {
			// Windows lists a stale size for a file that is still open.
			ri.Bytes = curSize
		}
		out = append(out, ri)
	}
	slices.SortFunc(out, func(a, b RecordingInfo) int { return b.Modified.Compare(a.Modified) })
	return out, nil
}

var errBadRecording = errors.New("no such recording")

// path returns the file of a recording, refusing names that could leave
// the directory.
func (r *recorder) path(name string) (string, error) {
	if name == "" || name != filepath.Base(name) || !strings.HasSuffix(name, ".ndjson") || strings.ContainsAny(name, `/\:`) {
		return "", errBadRecording
	}
	p := filepath.Join(r.dir, name)
	if _, err := os.Stat(p); err != nil {
		return "", errBadRecording
	}
	return p, nil
}

func (r *recorder) remove(name string) error {
	p, err := r.path(name)
	if err != nil {
		return err
	}
	if name == r.current() {
		return fmt.Errorf("%w: %s is being recorded; start a new recording first", errBadRequest, name)
	}
	return os.Remove(p)
}
