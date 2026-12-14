package gateway

import (
	"encoding/json"
	"sync"
	"sync/atomic"
	"time"
)

// flushEvery is how often buffered events go out to subscribers. One batch
// per 50 ms is enough for a 60 fps animation and keeps messages large.
const flushEvery = 50 * time.Millisecond

// mergeable event types come in bursts (a heartbeat every few ms per
// follower, an append per write): within one batch, those of the same type
// on the same link are merged into one, with Count saying how many.
var mergeable = map[string]bool{
	"heartbeat": true, "heartbeat_response": true,
	"append_sent": true, "append_response": true,
	"commit_advance": true, "apply": true,
	"client_request": true, "client_response": true,
}

type mergeKey struct {
	node, from, to, peer uint64
	typ                  string
	reject               bool
}

// coalesce merges bursts of mergeable events, keeping the last of each
// burst (with the highest index or commit) and the order of first
// appearance.
func coalesce(evs []Event) []Event {
	out := make([]Event, 0, len(evs))
	at := map[mergeKey]int{}
	for _, e := range evs {
		if !mergeable[e.Type] {
			out = append(out, e)
			continue
		}
		k := mergeKey{e.Node, e.From, e.To, e.Peer, e.Type, e.Reject}
		n := max(e.Count, 1)
		if i, ok := at[k]; ok {
			n += max(out[i].Count, 1)
			out[i] = e
			out[i].Count = n
			continue
		}
		at[k] = len(out)
		out = append(out, e)
	}
	return out
}

// subscriber is one WebSocket client.
type subscriber struct {
	ch      chan []byte
	dropped atomic.Int64
}

const subscriberBuffer = 512

// hub fans messages out to subscribers and the recorder.
type hub struct {
	mu      sync.Mutex
	subs    map[*subscriber]struct{}
	pending []Event
	rec     *recorder // may be nil

	sent atomic.Int64
}

func newHub(rec *recorder) *hub {
	return &hub{subs: map[*subscriber]struct{}{}, rec: rec}
}

// subscribeWith registers a subscriber whose first message is hello.
func (h *hub) subscribeWith(hello Message) *subscriber {
	s := &subscriber{ch: make(chan []byte, subscriberBuffer)}
	if data, err := marshalLine(hello); err == nil {
		s.ch <- data
	}
	h.mu.Lock()
	h.subs[s] = struct{}{}
	h.mu.Unlock()
	return s
}

func (h *hub) unsubscribe(s *subscriber) {
	h.mu.Lock()
	delete(h.subs, s)
	h.mu.Unlock()
}

// addEvents buffers events until the next flush.
func (h *hub) addEvents(evs []Event) {
	h.mu.Lock()
	h.pending = append(h.pending, evs...)
	h.mu.Unlock()
}

// flush sends the buffered events as one message.
func (h *hub) flush() {
	h.mu.Lock()
	evs := h.pending
	h.pending = nil
	h.mu.Unlock()
	if len(evs) == 0 {
		return
	}
	h.broadcast(Message{Type: MsgEvents, T: unixMilli(time.Now()), Events: coalesce(evs)})
}

// broadcast sends m to every subscriber without waiting: a subscriber
// whose buffer is full misses it, and is told how many it missed.
func (h *hub) broadcast(m Message) {
	data, err := marshalLine(m)
	if err != nil {
		return
	}
	if h.rec != nil {
		h.rec.write(m.Type, data)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for s := range h.subs {
		select {
		case s.ch <- data:
		default:
			s.dropped.Add(1)
		}
	}
	h.sent.Add(1)
}

// marshalLine encodes a message, stamping it with the current time if it
// has none.
func marshalLine(m Message) ([]byte, error) {
	if m.T == 0 {
		m.T = unixMilli(time.Now())
	}
	return json.Marshal(m)
}
