// Package kv is the replicated key-value store: the state machine that
// Raft log entries are applied to, and the gRPC service in front of it.
package kv

import (
	"bytes"
	"container/list"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"

	kvv1 "github.com/surya-8143/raftscope/gen/kv/v1"
	"github.com/surya-8143/raftscope/internal/raft"
)

var (
	// ErrSessionExpired is the result of a write whose client session was
	// evicted (or never existed) although its seq says it is not the
	// client's first write. Whether an earlier attempt of it executed is
	// unknown, so it is not executed again.
	ErrSessionExpired = errors.New("kv: client session expired")
	// ErrBadCommand is the result of a log entry that is not a valid
	// command.
	ErrBadCommand = errors.New("kv: malformed command")
)

// DefaultMaxSessions bounds the session table. When a new client would
// exceed it, the least recently used session is evicted. Eviction depends
// only on the order of applied entries, so every replica evicts the same
// sessions.
const DefaultMaxSessions = 10000

// Result is the outcome of a write.
type Result struct {
	// Index is the log index at which the write executed. A duplicate of
	// an executed write returns the original result, with its index.
	Index   uint64
	Deleted bool   // Delete: the key existed
	Swapped bool   // CompareAndSwap: the value was replaced
	Found   bool   // CompareAndSwap: the key existed before
	Current []byte // CompareAndSwap: the value before
	Err     error  // ErrSessionExpired or ErrBadCommand
}

type session struct {
	id     uint64
	seq    uint64
	result Result
	elem   *list.Element // position in the LRU list
}

// StateMachine is the key-value map and the table of client sessions. It
// is not safe for concurrent use: the node's driver goroutine owns it.
type StateMachine struct {
	data        map[string][]byte
	sessions    map[uint64]*session
	lru         *list.List // of *session, least recently used first
	maxSessions int
	// members is the address book: the gRPC address of every server in
	// the configuration, kept from configuration change entries.
	members map[raft.NodeID]string
}

// NewStateMachine returns an empty state machine. maxSessions <= 0 means
// DefaultMaxSessions.
func NewStateMachine(maxSessions int) *StateMachine {
	if maxSessions <= 0 {
		maxSessions = DefaultMaxSessions
	}
	return &StateMachine{
		data:        map[string][]byte{},
		sessions:    map[uint64]*session{},
		lru:         list.New(),
		maxSessions: maxSessions,
		members:     map[raft.NodeID]string{},
	}
}

// EncodeCommand returns the log entry payload for a write.
func EncodeCommand(cmd *kvv1.Command) ([]byte, error) { return proto.Marshal(cmd) }

// Apply executes the command in a committed log entry.
func (s *StateMachine) Apply(index uint64, data []byte) Result {
	var cmd kvv1.Command
	if err := proto.Unmarshal(data, &cmd); err != nil {
		return Result{Index: index, Err: ErrBadCommand}
	}
	var sess *kvv1.Session
	switch op := cmd.Op.(type) {
	case *kvv1.Command_Put:
		sess = op.Put.GetSession()
	case *kvv1.Command_Delete:
		sess = op.Delete.GetSession()
	case *kvv1.Command_CompareAndSwap:
		sess = op.CompareAndSwap.GetSession()
	default:
		return Result{Index: index, Err: ErrBadCommand}
	}

	var cs *session
	if id := sess.GetClientId(); id != 0 {
		seq := sess.GetSeq()
		cs = s.sessions[id]
		switch {
		case cs != nil && seq <= cs.seq:
			// A retry of a write that already executed (or an even older
			// one, which the client has stopped waiting for).
			s.lru.MoveToBack(cs.elem)
			if seq == cs.seq {
				return cs.result
			}
			return Result{Index: index, Err: ErrSessionExpired}
		case cs == nil && seq != 1:
			return Result{Index: index, Err: ErrSessionExpired}
		case cs == nil:
			cs = &session{id: id}
			cs.elem = s.lru.PushBack(cs)
			s.sessions[id] = cs
			if len(s.sessions) > s.maxSessions {
				old := s.lru.Remove(s.lru.Front()).(*session)
				delete(s.sessions, old.id)
			}
		default:
			s.lru.MoveToBack(cs.elem)
		}
		cs.seq = seq
	}

	r := Result{Index: index}
	switch op := cmd.Op.(type) {
	case *kvv1.Command_Put:
		s.data[op.Put.GetKey()] = nonNil(op.Put.GetValue())
	case *kvv1.Command_Delete:
		_, r.Deleted = s.data[op.Delete.GetKey()]
		delete(s.data, op.Delete.GetKey())
	case *kvv1.Command_CompareAndSwap:
		c := op.CompareAndSwap
		r.Current, r.Found = s.data[c.GetKey()]
		if c.GetExpectAbsent() && !r.Found || !c.GetExpectAbsent() && r.Found && bytes.Equal(r.Current, c.GetExpected()) {
			s.data[c.GetKey()] = nonNil(c.GetValue())
			r.Swapped = true
		}
	}
	if cs != nil {
		cs.result = r
	}
	return r
}

func nonNil(b []byte) []byte {
	if b == nil {
		return []byte{}
	}
	return b
}

// Get returns the value of key. The returned slice must not be modified.
func (s *StateMachine) Get(key string) ([]byte, bool) {
	v, ok := s.data[key]
	return v, ok
}

// KV is a key and its value.
type KV struct {
	Key   string
	Value []byte
}

// Scan returns up to limit keys starting with prefix (every one if limit
// is 0), in key order, and whether more keys match. The returned values
// must not be modified.
func (s *StateMachine) Scan(prefix string, limit int) ([]KV, bool) {
	var keys []string
	for k := range s.data {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	more := limit > 0 && len(keys) > limit
	if more {
		keys = keys[:limit]
	}
	out := make([]KV, len(keys))
	for i, k := range keys {
		out[i] = KV{Key: k, Value: s.data[k]}
	}
	return out, more
}

// Len returns the number of keys.
func (s *StateMachine) Len() int { return len(s.data) }

// Sessions returns the number of client sessions.
func (s *StateMachine) Sessions() int { return len(s.sessions) }

// Snapshot format, deterministic so that replicas with the same state
// produce the same bytes:
//
//	magic "RSKV" | version u8 |
//	keys uvarint | (key len uvarint | key | value len uvarint | value)...  sorted by key
//	sessions uvarint | (client u64 | seq uvarint | result)...  least recently used first
//	result: index uvarint | flags u8 | current len uvarint | current
//	members: (see EncodeAddresses)  sorted by ID; absent in version 1
const (
	snapMagic   = "RSKV"
	snapVersion = 2
)

// Result flags in a snapshot.
const (
	flagDeleted byte = 1 << iota
	flagSwapped
	flagFound
	flagExpired
	flagBadCommand
)

// Snapshot encodes the whole state.
func (s *StateMachine) Snapshot() []byte {
	b := append([]byte(snapMagic), snapVersion)
	keys := make([]string, 0, len(s.data))
	for k := range s.data {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	b = binary.AppendUvarint(b, uint64(len(keys)))
	for _, k := range keys {
		b = appendBytes(b, []byte(k))
		b = appendBytes(b, s.data[k])
	}
	b = binary.AppendUvarint(b, uint64(len(s.sessions)))
	for e := s.lru.Front(); e != nil; e = e.Next() {
		cs := e.Value.(*session)
		b = binary.LittleEndian.AppendUint64(b, cs.id)
		b = binary.AppendUvarint(b, cs.seq)
		r := cs.result
		b = binary.AppendUvarint(b, r.Index)
		var f byte
		for _, bit := range []struct {
			on   bool
			flag byte
		}{
			{r.Deleted, flagDeleted}, {r.Swapped, flagSwapped}, {r.Found, flagFound},
			{errors.Is(r.Err, ErrSessionExpired), flagExpired}, {errors.Is(r.Err, ErrBadCommand), flagBadCommand},
		} {
			if bit.on {
				f |= bit.flag
			}
		}
		b = append(b, f)
		b = appendBytes(b, r.Current)
	}
	return append(b, EncodeAddresses(s.members)...)
}

func appendBytes(b, p []byte) []byte {
	b = binary.AppendUvarint(b, uint64(len(p)))
	return append(b, p...)
}

// Restore replaces the state with a snapshot made by Snapshot.
func (s *StateMachine) Restore(snap []byte) error {
	d := decoder{b: snap}
	if len(snap) < len(snapMagic)+1 || string(snap[:len(snapMagic)]) != snapMagic {
		return fmt.Errorf("kv: not a snapshot")
	}
	version := snap[len(snapMagic)]
	if version != 1 && version != snapVersion {
		return fmt.Errorf("kv: unknown snapshot version %d", version)
	}
	d.b = d.b[len(snapMagic)+1:]
	n := d.uvarint()
	data := make(map[string][]byte, min(n, 1<<20))
	for i := uint64(0); i < n && d.err == nil; i++ {
		k := d.bytes()
		data[string(k)] = nonNil(d.bytes())
	}
	n = d.uvarint()
	sessions := make(map[uint64]*session, min(n, 1<<20))
	lru := list.New()
	for i := uint64(0); i < n && d.err == nil; i++ {
		cs := &session{id: d.u64(), seq: d.uvarint()}
		cs.result.Index = d.uvarint()
		f := d.byte()
		cs.result.Deleted, cs.result.Swapped, cs.result.Found = f&flagDeleted != 0, f&flagSwapped != 0, f&flagFound != 0
		switch {
		case f&flagExpired != 0:
			cs.result.Err = ErrSessionExpired
		case f&flagBadCommand != 0:
			cs.result.Err = ErrBadCommand
		}
		if cur := d.bytes(); len(cur) > 0 || f&flagFound != 0 {
			cs.result.Current = cur
		}
		cs.elem = lru.PushBack(cs)
		sessions[cs.id] = cs
	}
	members := map[raft.NodeID]string{}
	if version >= 2 && d.err == nil {
		members = d.addresses()
	}
	if d.err == nil && len(d.b) != 0 {
		d.err = fmt.Errorf("%d trailing bytes", len(d.b))
	}
	if d.err != nil {
		return fmt.Errorf("kv: corrupt snapshot: %w", d.err)
	}
	s.data, s.sessions, s.lru, s.members = data, sessions, lru, members
	return nil
}

type decoder struct {
	b   []byte
	err error
}

var errShort = errors.New("truncated")

func (d *decoder) uvarint() uint64 {
	if d.err != nil {
		return 0
	}
	v, n := binary.Uvarint(d.b)
	if n <= 0 {
		d.err = errShort
		return 0
	}
	d.b = d.b[n:]
	return v
}

func (d *decoder) u64() uint64 {
	if d.err != nil || len(d.b) < 8 {
		d.err = errShort
		return 0
	}
	v := binary.LittleEndian.Uint64(d.b)
	d.b = d.b[8:]
	return v
}

func (d *decoder) byte() byte {
	if d.err != nil || len(d.b) < 1 {
		d.err = errShort
		return 0
	}
	v := d.b[0]
	d.b = d.b[1:]
	return v
}

func (d *decoder) bytes() []byte {
	n := d.uvarint()
	if d.err != nil || uint64(len(d.b)) < n {
		d.err = errShort
		return nil
	}
	v := bytes.Clone(d.b[:n])
	d.b = d.b[n:]
	return v
}
