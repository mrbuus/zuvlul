package sim

import (
	"cmp"
	"fmt"
	"hash/fnv"
	"maps"
	"slices"

	"github.com/mrbuus/zuvlul/raft"
)

func sortedKeys[K cmp.Ordered, V any](m map[K]V) []K { return slices.Sorted(maps.Keys(m)) }

type slot struct{ index, term uint64 }

type entryFact struct{ hash, prevTerm uint64 }

type commitFact struct{ term, hash, byTerm uint64 }

// invariants watches the whole cluster from outside and checks the properties
// of Figure 3 of the Raft paper after every step of every node.
type invariants struct {
	leaders   map[uint64]uint64     // term -> leader
	entries   map[slot]entryFact    // every entry ever stored anywhere
	committed map[uint64]commitFact // by index
	maxCommit uint64
	states    map[uint64]uint64 // applied index -> state digest
}

func newInvariants() *invariants {
	return &invariants{leaders: map[uint64]uint64{}, entries: map[slot]entryFact{},
		committed: map[uint64]commitFact{}, states: map[uint64]uint64{}}
}

// view is what was true of a node at its previous step.
type view struct {
	valid          bool
	hard           raft.HardState
	role           raft.Role
	commit         uint64
	last, lastTerm uint64
	applied        uint64
	terms          map[uint64]uint64 // index -> term of entries already examined
}

func hashEntry(e raft.Entry) uint64 {
	h := fnv.New64a()
	h.Write([]byte{byte(e.Type)})
	h.Write(e.Data)
	return h.Sum64()
}

// check examines a node after a step whose effects became visible.
func (v *invariants) check(n *server, committed []raft.Entry) error {
	node := n.rep.Node()
	st := node.Status()
	was := &n.seen
	lastTerm, _ := node.Term(st.Last)

	if was.valid {
		if st.Term < was.hard.Term {
			return fmt.Errorf("term went back from %d to %d", was.hard.Term, st.Term)
		}
		if st.Term == was.hard.Term && was.hard.Vote != raft.None && st.Vote != was.hard.Vote {
			return fmt.Errorf("election safety: node %d changed its vote in term %d from %d to %d",
				st.ID, st.Term, was.hard.Vote, st.Vote)
		}
		if st.Commit < was.commit {
			return fmt.Errorf("commit index went back from %d to %d", was.commit, st.Commit)
		}
		if st.Role == raft.Leader && was.role == raft.Leader && st.Term == was.hard.Term {
			if t, ok := node.Term(was.last); st.Last < was.last || (ok && t != was.lastTerm) {
				return fmt.Errorf("leader append-only: leader %d rewrote its log at %d", st.ID, was.last)
			}
		}
	}

	// Log matching. If an (index, term) pair always has the same content and
	// the same predecessor term, then by induction two logs that share an
	// entry are identical up to it.
	for i := st.Last; i >= st.First; i-- {
		t, _ := node.Term(i)
		if was.terms[i] == t {
			break
		}
		prev, ok := node.Term(i - 1)
		if !ok {
			break
		}
		fact := entryFact{hashEntry(node.EntriesAfter(i - 1)[0]), prev}
		if old, ok := v.entries[slot{i, t}]; ok && old != fact {
			return fmt.Errorf("log matching: entry %d of term %d differs between nodes", i, t)
		}
		v.entries[slot{i, t}] = fact
		was.terms[i] = t
	}

	for _, e := range committed {
		fact := commitFact{e.Term, hashEntry(e), st.Term}
		if old, ok := v.committed[e.Index]; !ok {
			v.committed[e.Index] = fact
			v.maxCommit = max(v.maxCommit, e.Index)
		} else if old.term != e.Term || old.hash != fact.hash {
			return fmt.Errorf("state machine safety: node %d applied entry %d of term %d, but term %d was committed there",
				st.ID, e.Index, e.Term, old.term)
		}
	}

	if st.Role == raft.Leader {
		if other, ok := v.leaders[st.Term]; !ok {
			v.leaders[st.Term] = st.ID
			if err := v.leaderCompleteness(st, node); err != nil {
				return err
			}
		} else if other != st.ID {
			return fmt.Errorf("election safety: nodes %d and %d both lead term %d", other, st.ID, st.Term)
		}
	}

	if a := n.rep.Applied(); !was.valid || a != was.applied {
		d := n.rep.State().Digest()
		if old, ok := v.states[a]; ok && old != d {
			return fmt.Errorf("replicas diverge: different state after applying %d", a)
		}
		v.states[a] = d
	}
	n.seen = view{true, raft.HardState{Term: st.Term, Vote: st.Vote}, st.Role, st.Commit,
		st.Last, lastTerm, n.rep.Applied(), was.terms}
	return nil
}

// leaderCompleteness: a new leader holds everything committed in earlier terms.
func (v *invariants) leaderCompleteness(st raft.Status, node *raft.Node) error {
	for i := v.maxCommit; i >= st.First && i > 0; i-- {
		c, ok := v.committed[i]
		if !ok || c.byTerm >= st.Term {
			continue
		}
		if t, ok := node.Term(i); !ok || t != c.term {
			return fmt.Errorf("leader completeness: leader %d of term %d lacks committed entry %d (term %d)",
				st.ID, st.Term, i, c.term)
		}
	}
	return nil
}

// checkRecovery compares a restarted node with what it had promised. After a
// clean cut every acknowledged byte must be back; if the crash hit the middle
// of a disk write, that unfinished step may be visible or not.
func (v *invariants) checkRecovery(n *server, midWrite bool) error {
	node, was := n.rep.Node(), &n.seen
	hs := node.HardState()
	if hs.Term < was.hard.Term || (hs.Term == was.hard.Term && was.hard.Vote != 0 && hs.Vote != was.hard.Vote) {
		return fmt.Errorf("durability: node %d promised term/vote %v, recovered %v", n.id, was.hard, hs)
	}
	st := node.Status()
	if t, _ := node.Term(st.Last); !midWrite && (st.Last != was.last || t != was.lastTerm) {
		return fmt.Errorf("durability: node %d had log up to %d (term %d), recovered %d (term %d)",
			n.id, was.last, was.lastTerm, st.Last, t)
	}
	// What was recovered is the new promise: the next crash may come before
	// this node takes a step. Commit and applied restart from the snapshot.
	n.seen.hard = hs
	n.seen.last = st.Last
	n.seen.lastTerm, _ = node.Term(st.Last)
	n.seen.commit, n.seen.role, n.seen.applied = 0, raft.Follower, 0
	return nil
}
