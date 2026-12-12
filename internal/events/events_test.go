package events

import (
	"sync"
	"testing"
	"time"
)

func TestEmitterDeliversInOrder(t *testing.T) {
	e := NewEmitter(3)
	s := e.Subscribe(16)
	defer s.Close()
	for i := range 5 {
		e.Emit(Event{Type: CommitAdvance, Index: uint64(i + 1)})
	}
	for i := range 5 {
		ev := <-s.C()
		if ev.Seq != uint64(i+1) || ev.Index != uint64(i+1) || ev.Node != 3 || ev.Time.IsZero() {
			t.Fatalf("event %d: %+v", i, ev)
		}
	}
	if e.Emitted(CommitAdvance) != 5 {
		t.Fatalf("emitted count %d", e.Emitted(CommitAdvance))
	}
}

func TestEmitterNeverBlocksAndCountsOverflow(t *testing.T) {
	e := NewEmitter(1)
	slow := e.Subscribe(2)
	fast := e.Subscribe(100)
	done := make(chan struct{})
	go func() {
		for range 10 {
			e.Emit(Event{Type: Heartbeat})
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Emit blocked on a full subscriber")
	}
	if got := slow.TakeDropped(); got != 8 {
		t.Fatalf("slow subscriber dropped %d, want 8", got)
	}
	if got := slow.TakeDropped(); got != 0 {
		t.Fatalf("TakeDropped counted twice: %d", got)
	}
	if fast.TakeDropped() != 0 || len(fast.C()) != 10 {
		t.Fatalf("fast subscriber lost events: %d buffered", len(fast.C()))
	}
	if e.Dropped() != 8 {
		t.Fatalf("total dropped %d", e.Dropped())
	}
	slow.Close()
	fast.Close()
	if e.Subscribed() {
		t.Fatal("still subscribed after Close")
	}
}

func TestEmitterConcurrentUse(t *testing.T) {
	e := NewEmitter(1)
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(2)
		go func() {
			defer wg.Done()
			for range 1000 {
				e.Emit(Event{Type: Apply})
			}
		}()
		go func() {
			defer wg.Done()
			s := e.Subscribe(8)
			for range 100 {
				select {
				case <-s.C():
				default:
				}
			}
			s.Close()
		}()
	}
	wg.Wait()
	if e.Emitted(Apply) != 4000 {
		t.Fatalf("emitted %d", e.Emitted(Apply))
	}
}

func TestTypeNames(t *testing.T) {
	for ty := Type(1); int(ty) < NumTypes; ty++ {
		if ty.String() == "Unknown" {
			t.Errorf("type %d has no name", ty)
		}
	}
}
