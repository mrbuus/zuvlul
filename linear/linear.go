// Package linear decides whether a concurrent history is linearizable.
//
// The algorithm is Wing and Gong's search with Lowe's memoisation: walk the
// history in time order, tentatively linearize any operation that is legal in
// the current state, and backtrack at the first return that cannot be passed.
// Configurations (set of linearized operations, state) already explored are
// remembered, so each is visited once.
package linear

import (
	"cmp"
	"encoding/binary"
	"slices"
)

// Operation is one completed or abandoned call.
type Operation[I, O any] struct {
	Client int
	Input  I
	Output O
	Call   int64
	Return int64
	// Pending: the caller never learned the outcome. The operation may have
	// taken effect at any time after Call, or never. Return and Output are
	// ignored.
	Pending bool
}

// Model is a sequential specification. S must be comparable and immutable.
type Model[S comparable, I, O any] struct {
	Init S
	// Step returns the state after applying in, and whether out is a legal
	// answer. If known is false the answer was not observed; any will do.
	Step func(s S, in I, out O, known bool) (S, bool)
}

// Verdict is the result of a check.
type Verdict int

const (
	// Violation: no legal order exists.
	Violation Verdict = iota
	// Linearizable: a legal order was found.
	Linearizable
	// GaveUp: the step budget ran out first.
	GaveUp
)

func (v Verdict) String() string {
	return [...]string{"violation", "linearizable", "gave up"}[v]
}

// event is a node of the doubly linked list of calls and returns.
type event struct {
	op         int
	time       int64
	ret        *event // for a call: its return, nil if pending
	isReturn   bool
	prev, next *event
}

func (e *event) unlink() {
	e.prev.next = e.next
	if e.next != nil {
		e.next.prev = e.prev
	}
}

func (e *event) relink() {
	e.prev.next = e
	if e.next != nil {
		e.next.prev = e
	}
}

// Check searches for a linearization. maxSteps bounds the work; 0 means no
// bound. The search is exponential in the worst case, so split histories into
// independent parts (one per key) with Partition first.
func Check[S comparable, I, O any](m Model[S, I, O], ops []Operation[I, O], maxSteps int) Verdict {
	var events []*event
	returns := 0
	for i, op := range ops {
		call := &event{op: i, time: op.Call}
		events = append(events, call)
		if !op.Pending {
			call.ret = &event{op: i, time: op.Return, isReturn: true}
			events = append(events, call.ret)
			returns++
		}
	}
	// At equal times calls go first: the operations count as concurrent.
	slices.SortStableFunc(events, func(a, b *event) int {
		if c := cmp.Compare(a.time, b.time); c != 0 {
			return c
		}
		return cmp.Compare(btoi(a.isReturn), btoi(b.isReturn))
	})
	head := &event{}
	tail := head
	for _, e := range events {
		tail.next, e.prev = e, tail
		tail = e
	}

	type config struct {
		done  string
		state S
	}
	type frame struct {
		call  *event
		state S
	}
	seen := map[config]struct{}{}
	done := make([]byte, (len(ops)+7)/8+8)
	var stack []frame
	state := m.Init
	steps := 0

	for e := head.next; returns > 0; {
		if steps++; maxSteps > 0 && steps > maxSteps {
			return GaveUp
		}
		if !e.isReturn {
			op := &ops[e.op]
			next, ok := m.Step(state, op.Input, op.Output, !op.Pending)
			if ok {
				flip(done, e.op)
				c := config{string(done), next}
				if _, dup := seen[c]; !dup {
					seen[c] = struct{}{}
					stack = append(stack, frame{e, state})
					state = next
					e.unlink()
					if e.ret != nil {
						e.ret.unlink()
						returns--
					}
					e = head.next
					continue
				}
				flip(done, e.op)
			}
			// While returns > 0 a return event lies ahead, so next != nil.
			e = e.next
			continue
		}
		// This operation has returned but is not linearized: undo a choice.
		if len(stack) == 0 {
			return Violation
		}
		top := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		state = top.state
		flip(done, top.call.op)
		if top.call.ret != nil {
			top.call.ret.relink()
			returns++
		}
		top.call.relink()
		e = top.call.next
	}
	return Linearizable
}

func flip(bits []byte, i int) {
	w := bits[i/8:]
	binary.LittleEndian.PutUint64(w, binary.LittleEndian.Uint64(w)^1<<(i%8))
}

func btoi(b bool) int {
	if b {
		return 1
	}
	return 0
}

// Partition splits a history by key. A history over independent objects is
// linearizable exactly when each object's part is (Herlihy and Wing).
func Partition[K cmp.Ordered, I, O any](ops []Operation[I, O], key func(I) K) [][]Operation[I, O] {
	parts := map[K][]Operation[I, O]{}
	var order []K
	for _, op := range ops {
		k := key(op.Input)
		if _, ok := parts[k]; !ok {
			order = append(order, k)
		}
		parts[k] = append(parts[k], op)
	}
	slices.Sort(order)
	out := make([][]Operation[I, O], 0, len(order))
	for _, k := range order {
		out = append(out, parts[k])
	}
	return out
}
