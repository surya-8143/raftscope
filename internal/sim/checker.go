package sim

import (
	"fmt"
	"hash/fnv"
	"slices"

	"github.com/surya-8143/raftscope/internal/raft"
)

// checker verifies Raft's safety properties (Figure 3 of the Raft paper)
// incrementally, after every Ready of every node:
//
//   - Election Safety: at most one leader per term.
//   - Leader Append-Only: a leader never overwrites or deletes its entries.
//   - Log Matching: if two logs contain an entry with the same index and
//     term, the logs are identical up to that index.
//   - Leader Completeness: a leader's log contains every entry committed in
//     an earlier term.
//   - State Machine Safety: no two servers apply different entries at the
//     same index.
//
// It also checks that persisted terms never go back, that a vote is never
// changed within a term, and that the commit index never decreases; and,
// for membership changes (thesis §4.1), that a leader is a voter of its
// own configuration, and that it appends a configuration change only once
// every earlier change in its log has committed and it has committed an
// entry of its own term.
type checker struct {
	c *Cluster

	leaderOf map[uint64]raft.NodeID

	// registry maps (index, term) to the entry's previous term and payload
	// hash. Raft guarantees an (index, term) pair identifies a single entry
	// for all time, and that the entry before it is identified too; checking
	// every persisted entry against the registry therefore checks Log
	// Matching for every pair of logs, at every point in time.
	registry map[[2]uint64]regEntry

	// committed[i-1] describes the entry committed at index i.
	committed []commitRec
	// conf is the configuration as of the global commit frontier, and
	// confChanges counts the changes committed after the bootstrap.
	conf        raft.ConfState
	confChanges int
}

type regEntry struct{ prevTerm, hash uint64 }

type commitRec struct {
	term, hash uint64
	// commitTerm is the term of the first node observed committing this
	// entry. The entry was committed in that term or an earlier one.
	commitTerm uint64
	by         raft.NodeID
}

func newChecker(c *Cluster) *checker {
	boot := raft.BootstrapEntry(c.initialVoters(), nil)
	return &checker{c: c, leaderOf: map[uint64]raft.NodeID{},
		registry:  map[[2]uint64]regEntry{{1, 1}: {hash: entryHash(boot)}},
		committed: []commitRec{{term: 1, hash: entryHash(boot)}},
		conf:      raft.ConfState{Voters: c.initialVoters()}}
}

func entryHash(e raft.Entry) uint64 {
	h := fnv.New64a()
	h.Write([]byte{byte(e.Type)})
	h.Write(e.Data)
	return h.Sum64()
}

func (k *checker) fail(format string, args ...any) { k.c.fail(fmt.Errorf(format, args...)) }

// afterPersist runs once a Ready's HardState and Entries are on storage.
func (k *checker) afterPersist(n *simNode, rd raft.Ready, prevHS raft.HardState, prevLast uint64) {
	if hs := rd.HardState; !hs.IsEmpty() {
		switch {
		case hs.Term < prevHS.Term:
			k.fail("%v: persisted term went back from %d to %d", n.id, prevHS.Term, hs.Term)
		case hs.Term == prevHS.Term && prevHS.Vote != raft.None && hs.Vote != prevHS.Vote:
			k.fail("%v: vote changed within term %d from %v to %v", n.id, hs.Term, prevHS.Vote, hs.Vote)
		case hs.Commit < n.lastCommit:
			k.fail("%v: commit index decreased from %d to %d", n.id, n.lastCommit, hs.Commit)
		}
	}

	if len(rd.Entries) > 0 && n.state == raft.StateLeader && rd.SoftState == nil && rd.Entries[0].Index <= prevLast {
		k.fail("%v: leader overwrote its log at %d (last was %d)", n.id, rd.Entries[0].Index, prevLast)
	}
	if n.state == raft.StateLeader && (rd.SoftState == nil || rd.SoftState.State == raft.StateLeader) {
		commit := max(n.lastCommit, rd.HardState.Commit)
		for _, e := range rd.Entries {
			if e.Type == raft.EntryConfChange {
				k.onLeaderConfChange(n, e, commit)
			}
		}
	}
	for _, e := range rd.Entries {
		key := [2]uint64{e.Index, e.Term}
		re := regEntry{prevTerm: n.storage.term(e.Index - 1), hash: entryHash(e)}
		if old, ok := k.registry[key]; !ok {
			k.registry[key] = re
		} else if old != re {
			k.fail("%v: log matching violated at index %d term %d: prevTerm %d vs %d, hash %x vs %x",
				n.id, e.Index, e.Term, re.prevTerm, old.prevTerm, re.hash, old.hash)
		}
	}

	if rd.SoftState != nil && rd.SoftState.State == raft.StateLeader {
		k.onLeader(n)
	}
	if !rd.HardState.IsEmpty() && rd.HardState.Commit > n.lastCommit {
		k.onCommit(n, rd.HardState.Commit)
	}
}

func (k *checker) onLeader(n *simNode) {
	term := n.term
	if prev, ok := k.leaderOf[term]; ok && prev != n.id {
		k.fail("election safety violated: %v and %v are both leaders of term %d", prev, n.id, term)
		return
	}
	k.leaderOf[term] = n.id
	if cs := n.raft.Conf(); !slices.Contains(cs.Voters, n.id) {
		k.fail("%v became leader of term %d but is not a voter of its configuration %+v", n.id, term, cs)
		return
	}
	for i, rec := range k.committed {
		index := uint64(i + 1)
		if rec.commitTerm >= term || n.storage.compacted(index) && index < n.storage.snapIndex() {
			continue // entries inside a snapshot are checked when it is restored
		}
		if got := n.storage.term(index); got != rec.term {
			k.fail("leader completeness violated: leader %v of term %d has term %d at index %d, committed term %d (by %v)",
				n.id, term, got, index, rec.term, rec.by)
			return
		}
	}
}

func (k *checker) onCommit(n *simNode, commit uint64) {
	for i := n.lastCommit + 1; i <= commit; i++ {
		if n.storage.compacted(i) {
			// Committed through a snapshot: its contents are checked
			// against this list in onRestore.
			if i > uint64(len(k.committed)) {
				k.fail("%v committed index %d through a snapshot past the global commit frontier %d", n.id, i, len(k.committed))
				return
			}
			continue
		}
		e, ok := n.storage.entry(i)
		if !ok {
			k.fail("%v: committed index %d is not on storage (last %d)", n.id, i, n.storage.lastIndex())
			return
		}
		rec := commitRec{term: e.Term, hash: entryHash(e), commitTerm: n.term, by: n.id}
		switch {
		case i == uint64(len(k.committed))+1:
			k.committed = append(k.committed, rec)
			if e.Type == raft.EntryConfChange {
				k.onConfCommit(n, e)
			}
		case i <= uint64(len(k.committed)):
			old := k.committed[i-1]
			if old.term != rec.term || old.hash != rec.hash {
				k.fail("%v committed term %d at index %d, but %v committed term %d there",
					n.id, rec.term, i, old.by, old.term)
				return
			}
		default:
			k.fail("%v committed index %d past the global commit frontier %d", n.id, i, len(k.committed))
			return
		}
	}
	n.lastCommit = commit
}

// onRestore checks a state machine restored from a snapshot: every entry it
// covers must be exactly what was committed at that index.
func (k *checker) onRestore(n *simNode, meta raft.SnapshotMeta, ents []raft.Entry) {
	if uint64(len(ents)) != meta.Index {
		k.fail("%v: snapshot at %d holds %d entries", n.id, meta.Index, len(ents))
		return
	}
	if meta.Index > uint64(len(k.committed)) {
		k.fail("%v: snapshot at %d is past the global commit frontier %d", n.id, meta.Index, len(k.committed))
		return
	}
	if meta.Index > 0 && ents[meta.Index-1].Term != meta.Term {
		k.fail("%v: snapshot at %d claims term %d, its last entry has term %d", n.id, meta.Index, meta.Term, ents[meta.Index-1].Term)
		return
	}
	for i, e := range ents {
		if rec := k.committed[i]; rec.term != e.Term || rec.hash != entryHash(e) {
			k.fail("state machine safety violated: %v restored a snapshot with term %d at index %d, committed was term %d",
				n.id, e.Term, i+1, rec.term)
			return
		}
	}
}

// onApply checks State Machine Safety.
func (k *checker) onApply(n *simNode, e raft.Entry) {
	want := uint64(len(n.applied)) + 1
	if e.Index != want {
		k.fail("%v applied index %d, expected %d", n.id, e.Index, want)
		return
	}
	if e.Index > n.lastCommit {
		k.fail("%v applied index %d above its commit index %d", n.id, e.Index, n.lastCommit)
		return
	}
	if e.Index > uint64(len(k.committed)) {
		k.fail("%v applied index %d that nobody committed", n.id, e.Index)
		return
	}
	if rec := k.committed[e.Index-1]; rec.term != e.Term || rec.hash != entryHash(e) {
		k.fail("state machine safety violated: %v applied term %d at index %d, committed was term %d",
			n.id, e.Term, e.Index, rec.term)
	}
}

// Leaders returns the leader recorded for each term so far.
func (c *Cluster) Leaders() map[uint64]raft.NodeID { return c.check.leaderOf }

// CommittedIndex returns the highest index known committed anywhere.
func (c *Cluster) CommittedIndex() uint64 { return uint64(len(c.check.committed)) }

// onRead checks a confirmed linearizable read: it must come from the node
// it was issued to, only once, and its index must cover every entry that
// was committed (anywhere) before the read was issued; otherwise a deposed
// leader could serve stale data.
func (k *checker) onRead(n *simNode, rs raft.ReadState, r *simRead) {
	switch {
	case r == nil || r.node != n.id:
		k.fail("%v answered read %d, which it was never asked", n.id, rs.RequestCtx)
	case r.served:
		k.fail("%v answered read %d twice", n.id, rs.RequestCtx)
	case rs.Index < r.frontier:
		k.fail("linearizability violated: %v confirmed read %d at index %d, but %d entries had committed before it was issued",
			n.id, rs.RequestCtx, rs.Index, r.frontier)
	case rs.Index > n.lastCommit:
		k.fail("%v confirmed read %d at index %d beyond its commit index %d", n.id, rs.RequestCtx, rs.Index, n.lastCommit)
	default:
		r.served, r.index = true, rs.Index
	}
}

// onLeaderConfChange checks a configuration change a leader appended at
// e.Index, when its commit index was commit.
func (k *checker) onLeaderConfChange(n *simNode, e raft.Entry, commit uint64) {
	if e.Index <= commit {
		return
	}
	if t := n.storage.term(commit); t != n.term && commit < e.Index {
		// The Ongaro fix: without an entry of its own term committed, the
		// leader may not know the latest committed configuration.
		k.fail("%v appended a configuration change at %d in term %d before committing an entry of its term (commit %d has term %d)",
			n.id, e.Index, n.term, commit, t)
		return
	}
	for i := commit + 1; i < e.Index; i++ {
		if prev, ok := n.storage.entry(i); ok && prev.Type == raft.EntryConfChange {
			k.fail("%v appended a configuration change at %d while the one at %d was uncommitted (commit %d)",
				n.id, e.Index, i, commit)
			return
		}
	}
}

// onConfCommit advances the committed configuration. A committed change
// must apply to the configuration before it.
func (k *checker) onConfCommit(n *simNode, e raft.Entry) {
	cc, err := raft.UnmarshalConfChange(e.Data)
	if err == nil {
		var cs raft.ConfState
		if cs, err = k.conf.Apply(cc); err == nil {
			k.conf = cs
			k.confChanges++
			k.c.tracef("configuration %+v committed at %d", cs, e.Index)
			return
		}
	}
	k.fail("%v committed configuration change at %d that does not apply to %+v: %v", n.id, e.Index, k.conf, err)
}
