package raft

import "fmt"

// raftLog is the in-memory log. entries[i] has index offset+1+i; everything up
// to and including offset has been compacted away.
type raftLog struct {
	offset     uint64
	offsetTerm uint64
	entries    []Entry

	stable    uint64 // last index already handed out for persistence
	committed uint64
	applied   uint64 // last index already handed out for application
}

func (l *raftLog) last() uint64 { return l.offset + uint64(len(l.entries)) }

func (l *raftLog) lastTerm() uint64 {
	t, _ := l.term(l.last())
	return t
}

// term returns the term of entry i, or false if i is compacted or not present.
func (l *raftLog) term(i uint64) (uint64, bool) {
	switch {
	case i == l.offset:
		return l.offsetTerm, true
	case i < l.offset || i > l.last():
		return 0, false
	}
	return l.entries[i-l.offset-1].Term, true
}

func (l *raftLog) matches(i, term uint64) bool {
	t, ok := l.term(i)
	return ok && t == term
}

// slice returns entries lo..hi inclusive. The result aliases the log but is
// never modified: truncate caps the slice, so later appends reallocate.
func (l *raftLog) slice(lo, hi uint64) []Entry {
	if lo > hi {
		return nil
	}
	if lo <= l.offset || hi > l.last() {
		panic(fmt.Sprintf("raft: slice [%d,%d] outside log (%d,%d]", lo, hi, l.offset, l.last()))
	}
	a, b := lo-l.offset-1, hi-l.offset
	return l.entries[a:b:b]
}

// batch returns entries from lo limited to maxBytes, but at least one.
func (l *raftLog) batch(lo uint64, maxBytes int) []Entry {
	hi, size := lo, 0
	for ; hi <= l.last(); hi++ {
		size += len(l.entries[hi-l.offset-1].Data) + 24
		if size > maxBytes && hi > lo {
			break
		}
	}
	return l.slice(lo, hi-1)
}

// truncateAfter drops every entry with index > i.
func (l *raftLog) truncateAfter(i uint64) {
	if i < l.committed {
		panic(fmt.Sprintf("raft: truncating committed entries: to %d, committed %d", i, l.committed))
	}
	n := i - l.offset
	l.entries = l.entries[:n:n]
	l.stable = min(l.stable, i)
}

func (l *raftLog) append(es ...Entry) { l.entries = append(l.entries, es...) }

func (l *raftLog) commitTo(i uint64) bool {
	i = min(i, l.last())
	if i <= l.committed {
		return false
	}
	l.committed = i
	return true
}

// compact forgets entries up to and including i.
func (l *raftLog) compact(i uint64) {
	if i <= l.offset {
		return
	}
	t, _ := l.term(i)
	l.entries = append([]Entry(nil), l.entries[i-l.offset:]...)
	l.offset, l.offsetTerm = i, t
}

// reset empties the log and starts it after a snapshot.
func (l *raftLog) reset(index, term uint64) {
	*l = raftLog{offset: index, offsetTerm: term, stable: index, committed: index, applied: index}
}

// lastNotAfterTerm finds the largest index <= i whose term is <= term. Both
// sides use it to skip over entries that cannot match.
func (l *raftLog) lastNotAfterTerm(i, term uint64) uint64 {
	i = min(i, l.last())
	for i > l.offset {
		if t, _ := l.term(i); t <= term {
			break
		}
		i--
	}
	return i
}
