package gateway

import (
	"encoding/json"
	"slices"
	"testing"
)

func TestCoalesce(t *testing.T) {
	hb := func(to, commit uint64) Event {
		return Event{Node: 1, Type: "heartbeat", From: 1, To: to, Commit: commit}
	}
	evs := []Event{
		hb(2, 5),
		{Node: 1, Type: "became_leader", Term: 3},
		hb(3, 5),
		hb(2, 6),
		{Node: 2, Type: "heartbeat_response", From: 2, To: 1, Reject: true},
		{Node: 2, Type: "heartbeat_response", From: 2, To: 1},
		hb(2, 7),
		{Node: 1, Type: "became_leader", Term: 4},
		{Node: 1, Type: "apply", Index: 9, Count: 3},
		{Node: 1, Type: "apply", Index: 12},
	}
	got := coalesce(evs)
	want := []Event{
		{Node: 1, Type: "heartbeat", From: 1, To: 2, Commit: 7, Count: 3},
		{Node: 1, Type: "became_leader", Term: 3},
		hb(3, 5),
		{Node: 2, Type: "heartbeat_response", From: 2, To: 1, Reject: true},
		{Node: 2, Type: "heartbeat_response", From: 2, To: 1},
		{Node: 1, Type: "became_leader", Term: 4},
		{Node: 1, Type: "apply", Index: 12, Count: 4},
	}
	if !slices.Equal(got, want) {
		t.Fatalf("coalesce:\n got %+v\nwant %+v", got, want)
	}
	if out := coalesce(nil); len(out) != 0 {
		t.Fatalf("coalesce(nil) = %v", out)
	}
}

// A subscriber that does not read misses messages instead of blocking the
// hub, and the count of what it missed is kept for the overflow message.
func TestHubSlowSubscriber(t *testing.T) {
	h := newHub(nil)
	slow := h.subscribeWith(Message{Type: MsgHello, Version: FormatVersion})
	fast := h.subscribeWith(Message{Type: MsgHello})
	var got []Message
	for i := range subscriberBuffer + 10 {
		h.broadcast(Message{Type: MsgAction, Action: &Action{Kind: "kv", Detail: "x"}})
		if i%2 == 0 {
			for len(fast.ch) > 0 {
				var m Message
				if err := json.Unmarshal(<-fast.ch, &m); err != nil {
					t.Fatal(err)
				}
				got = append(got, m)
			}
		}
	}
	for len(fast.ch) > 0 {
		var m Message
		json.Unmarshal(<-fast.ch, &m)
		got = append(got, m)
	}
	if len(got) != subscriberBuffer+11 || got[0].Type != MsgHello || fast.dropped.Load() != 0 {
		t.Fatalf("fast subscriber got %d messages (first %q), dropped %d", len(got), got[0].Type, fast.dropped.Load())
	}
	// The hello took one slot of the slow subscriber's buffer.
	if n, d := len(slow.ch), slow.dropped.Load(); n != subscriberBuffer || d != 11 {
		t.Fatalf("slow subscriber: %d buffered, %d dropped; want %d and 11", n, d, subscriberBuffer)
	}
	var first Message
	json.Unmarshal(<-slow.ch, &first)
	if first.Type != MsgHello || first.Version != FormatVersion || first.T == 0 {
		t.Fatalf("first message %+v, want a stamped hello", first)
	}
	h.unsubscribe(slow)
	h.broadcast(Message{Type: MsgStatus})
	if d := slow.dropped.Load(); d != 11 {
		t.Fatalf("an unsubscribed subscriber still counts drops: %d", d)
	}
}

// Events are buffered and go out as one coalesced message per flush.
func TestHubFlush(t *testing.T) {
	h := newHub(nil)
	s := h.subscribeWith(Message{Type: MsgHello})
	<-s.ch
	h.flush()
	if len(s.ch) != 0 {
		t.Fatal("an empty flush sent a message")
	}
	h.addEvents([]Event{{Node: 1, Type: "heartbeat", From: 1, To: 2}})
	h.addEvents([]Event{{Node: 1, Type: "heartbeat", From: 1, To: 2}, {Node: 2, Type: "vote_granted", Peer: 3}})
	h.flush()
	var m Message
	if err := json.Unmarshal(<-s.ch, &m); err != nil {
		t.Fatal(err)
	}
	if m.Type != MsgEvents || len(m.Events) != 2 || m.Events[0].Count != 2 || m.Events[1].Type != "vote_granted" {
		t.Fatalf("flushed %+v", m)
	}
}
