package linear

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
)

func op(client int, call, ret int64, in KVInput, out KVOutput) KVOperation {
	in.Key = "k"
	return KVOperation{Client: client, Call: call, Return: ret, Input: in, Output: out}
}

func pend(o KVOperation) KVOperation { o.Pending = true; return o }

func put(v string) KVInput { return KVInput{Kind: Put, Value: v} }
func saw(v string) KVOutput {
	return KVOutput{Found: v != "", Value: v}
}

var get = KVInput{Kind: Get}

func TestKnownHistories(t *testing.T) {
	ok := KVOutput{OK: true}
	cases := []struct {
		name string
		ops  []KVOperation
		want Verdict
	}{
		{"empty", nil, Linearizable},
		{"sequential", []KVOperation{op(1, 1, 2, put("a"), ok), op(1, 3, 4, get, saw("a"))}, Linearizable},
		{"stale read", []KVOperation{op(1, 1, 2, put("a"), ok), op(1, 3, 4, put("b"), ok), op(2, 5, 6, get, saw("a"))}, Violation},
		{"read of a concurrent write, either way", []KVOperation{op(1, 1, 10, put("a"), ok),
			op(2, 2, 3, get, saw("")), op(2, 4, 5, get, saw("a"))}, Linearizable},
		{"new then old value", []KVOperation{op(1, 1, 10, put("a"), ok),
			op(2, 2, 3, get, saw("a")), op(3, 4, 5, get, saw(""))}, Violation},
		{"value from nowhere", []KVOperation{op(1, 1, 2, get, saw("x"))}, Violation},
		{"pending write seen late", []KVOperation{pend(op(1, 1, 0, put("a"), ok)),
			op(2, 5, 6, get, saw("")), op(2, 7, 8, get, saw("a"))}, Linearizable},
		{"pending write never seen", []KVOperation{pend(op(1, 1, 0, put("a"), ok)), op(2, 5, 6, get, saw(""))}, Linearizable},
		{"pending write cannot precede its call", []KVOperation{op(2, 1, 2, get, saw("a")), pend(op(1, 3, 0, put("a"), ok))}, Violation},
		{"pending write takes effect once", []KVOperation{pend(op(1, 1, 0, put("a"), ok)), op(2, 2, 3, get, saw("a")),
			op(2, 4, 5, put("b"), ok), op(2, 6, 7, get, saw("a"))}, Violation},
		{"two winners of one cas", []KVOperation{op(1, 1, 5, KVInput{Kind: CAS, ExpectAbsent: true, Value: "a"}, ok),
			op(2, 1, 5, KVInput{Kind: CAS, ExpectAbsent: true, Value: "b"}, ok)}, Violation},
		{"double delete", []KVOperation{op(1, 1, 2, put("a"), ok), op(1, 3, 6, KVInput{Kind: Delete}, ok),
			op(2, 3, 6, KVInput{Kind: Delete}, ok)}, Violation},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got, _ := CheckKV(c.ops, 0); got != c.want {
				t.Errorf("got %v, want %v", got, c.want)
			}
		})
	}
}

// bruteForce tries every order of every subset of pending operations. It is
// written without looking at Check, to serve as an independent oracle.
func bruteForce(ops []KVOperation) bool {
	used := make([]bool, len(ops))
	var rec func(s KVState) bool
	rec = func(s KVState) bool {
		complete := true
		for i := range ops {
			if !used[i] && !ops[i].Pending {
				complete = false
			}
		}
		if complete {
			return true
		}
		for i := range ops {
			if used[i] {
				continue
			}
			first := true // nothing unused may have returned before i was called
			for j := range ops {
				if !used[j] && !ops[j].Pending && ops[j].Return < ops[i].Call {
					first = false
				}
			}
			if !first {
				continue
			}
			if next, ok := KV.Step(s, ops[i].Input, ops[i].Output, !ops[i].Pending); ok {
				used[i] = true
				if rec(next) {
					return true
				}
				used[i] = false
			}
		}
		return false
	}
	return rec(KVState{})
}

func randomHistory(r *rand.Rand) []KVOperation {
	n := 1 + r.IntN(7)
	times := r.Perm(4 * n)
	vals := []string{"a", "b"}
	ops := make([]KVOperation, n)
	for i := range ops {
		a, b := int64(times[2*i]), int64(times[2*i+1])
		in := KVInput{Kind: Kind(r.IntN(4)), Key: "k", Value: vals[r.IntN(2)], Expect: vals[r.IntN(2)], ExpectAbsent: r.IntN(3) == 0}
		out := KVOutput{OK: r.IntN(2) == 0, Found: r.IntN(3) > 0}
		if in.Kind == CAS && out.OK {
			out.Found = false
		}
		if out.Found {
			out.Value = vals[r.IntN(2)]
		}
		ops[i] = KVOperation{Client: i, Call: min(a, b), Return: max(a, b), Input: in, Output: out, Pending: r.IntN(5) == 0}
	}
	return ops
}

func TestAgainstBruteForce(t *testing.T) {
	counts := map[Verdict]int{}
	for seed := range uint64(60000) {
		ops := randomHistory(rand.New(rand.NewPCG(seed, 1)))
		want := Violation
		if bruteForce(ops) {
			want = Linearizable
		}
		if got := Check(KV, ops, 0); got != want {
			var s string
			for _, o := range ops {
				s += FormatKV(o) + "\n"
			}
			t.Fatalf("seed %d: got %v, want %v\n%s", seed, got, want, s)
		}
		counts[want]++
	}
	t.Logf("verdicts: %v", counts)
	if counts[Violation] < 1000 || counts[Linearizable] < 1000 {
		t.Errorf("unbalanced test: %v", counts)
	}
}

// TestLongHistory runs a correct atomic register with overlapping intervals,
// then corrupts one read.
func TestLongHistory(t *testing.T) {
	r := rand.New(rand.NewPCG(7, 7))
	var ops []KVOperation
	s := KVState{}
	for i := range int64(5000) {
		at := i * 10 // linearization point; the interval stretches around it
		in := KVInput{Kind: Kind(r.IntN(2)), Key: "k", Value: fmt.Sprint(i)}
		out := KVOutput{Found: s.Exists, Value: s.Value}
		s, _ = KV.Step(s, in, out, false)
		ops = append(ops, KVOperation{Client: int(i), Call: at - r.Int64N(40), Return: at + 1 + r.Int64N(40), Input: in, Output: out})
	}
	if v := Check(KV, ops, 5_000_000); v != Linearizable {
		t.Fatalf("good history: %v", v)
	}
	bad := slices.Clone(ops)
	for i := 4000; ; i++ {
		if bad[i].Input.Kind == Get {
			bad[i].Output.Value = "0-stale"
			break
		}
	}
	if v := Check(KV, bad, 5_000_000); v != Violation {
		t.Fatalf("bad history: %v", v)
	}
}

func TestBudget(t *testing.T) {
	ops := []KVOperation{op(1, 1, 2, put("a"), KVOutput{}), op(1, 3, 4, get, saw("a"))}
	if v := Check(KV, ops, 1); v != GaveUp {
		t.Errorf("got %v", v)
	}
}
