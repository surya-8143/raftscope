package raft

// progress is the leader's bookkeeping for one follower (Figure 2,
// "Volatile state on leaders": nextIndex and matchIndex), plus flow control.
type progress struct {
	// match is the highest index known to be replicated on the follower.
	match uint64
	// next is the index of the next entry to send.
	next uint64

	state ProgressState
	// probeSent pauses a probing follower after one AppendEntries until it
	// answers or the next heartbeat fires.
	probeSent bool
	// inflight bounds the number of unacknowledged AppendEntries in
	// replicate state.
	inflight inflights

	// recentActive is set whenever the follower responds; CheckQuorum
	// clears it once per election timeout.
	recentActive bool
	// readSeq is the highest leader ReadSeq the follower has echoed.
	readSeq uint64

	// pendingSnapshot is the index of the snapshot being sent in snapshot
	// state, and snapOffset how many of its bytes the follower confirmed.
	pendingSnapshot uint64
	snapOffset      uint64
}

func newProgress(next uint64, maxInflight int) *progress {
	return &progress{next: next, inflight: newInflights(maxInflight)}
}

func (pr *progress) becomeProbe() {
	pr.state = ProgressProbe
	pr.probeSent = false
	pr.inflight.reset()
}

// becomeSnapshot starts sending the snapshot at index from its first byte.
// probeSent pauses the follower while a chunk is in flight.
func (pr *progress) becomeSnapshot(index uint64) {
	pr.state = ProgressSnapshot
	pr.probeSent = false
	pr.inflight.reset()
	pr.pendingSnapshot = index
	pr.snapOffset = 0
}

func (pr *progress) becomeReplicate() {
	pr.state = ProgressReplicate
	pr.probeSent = false
	pr.next = pr.match + 1
	pr.inflight.reset()
}

// maybeUpdate records a successful append ending at index n. It returns
// whether match advanced.
func (pr *progress) maybeUpdate(n uint64) bool {
	updated := false
	if pr.match < n {
		pr.match = n
		updated = true
	}
	if pr.next < n+1 {
		pr.next = n + 1
	}
	return updated
}

// isPaused reports whether the leader must hold back further appends.
func (pr *progress) isPaused() bool {
	switch pr.state {
	case ProgressProbe, ProgressSnapshot:
		return pr.probeSent
	case ProgressReplicate:
		return pr.inflight.full()
	}
	return false
}

// inflights is a ring buffer of the last indexes of in-flight AppendEntries.
type inflights struct {
	buf   []uint64
	start int
	count int
}

func newInflights(size int) inflights {
	if size < 1 {
		size = 1
	}
	return inflights{buf: make([]uint64, size)}
}

func (in *inflights) full() bool { return in.count == len(in.buf) }

func (in *inflights) add(last uint64) {
	if in.full() {
		panic("raft: inflights overflow")
	}
	in.buf[(in.start+in.count)%len(in.buf)] = last
	in.count++
}

// freeLE releases every in-flight message whose last index is <= to.
func (in *inflights) freeLE(to uint64) {
	for in.count > 0 && in.buf[in.start] <= to {
		in.start = (in.start + 1) % len(in.buf)
		in.count--
	}
	if in.count == 0 {
		in.start = 0
	}
}

func (in *inflights) reset() { in.start, in.count = 0, 0 }
