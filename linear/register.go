package linear

import "fmt"

// Kind is an operation on the key-value store.
type Kind uint8

// The operations of the store.
const (
	Get Kind = iota
	Put
	Delete
	CAS
)

// KVInput is a request on one key.
type KVInput struct {
	Kind         Kind
	Key          string
	Value        string
	Expect       string
	ExpectAbsent bool
}

// KVOutput is the observed answer.
type KVOutput struct {
	OK    bool // Delete: existed. CAS: swapped.
	Found bool // Get, and CAS that did not swap
	Value string
}

// KVState is the state of one key.
type KVState struct {
	Exists bool
	Value  string
}

// KV is the sequential specification of a single key.
var KV = Model[KVState, KVInput, KVOutput]{
	Step: func(s KVState, in KVInput, out KVOutput, known bool) (KVState, bool) {
		switch in.Kind {
		case Get:
			return s, !known || (out.Found == s.Exists && out.Value == s.Value)
		case Put:
			return KVState{true, in.Value}, true
		case Delete:
			return KVState{}, !known || out.OK == s.Exists
		case CAS:
			swap := s.Exists && !in.ExpectAbsent && s.Value == in.Expect || !s.Exists && in.ExpectAbsent
			if swap {
				return KVState{true, in.Value}, !known || out.OK
			}
			return s, !known || (!out.OK && out.Found == s.Exists && out.Value == s.Value)
		}
		return s, false
	},
}

// KVOperation is an operation on the store.
type KVOperation = Operation[KVInput, KVOutput]

// CheckKV checks a history key by key and returns the first offending part.
func CheckKV(ops []KVOperation, maxStepsPerKey int) (Verdict, []KVOperation) {
	result := Linearizable
	var part []KVOperation
	for _, p := range Partition(ops, func(in KVInput) string { return in.Key }) {
		// An unanswered read constrains nothing; dropping it is free speed.
		kept := p[:0:0]
		for _, op := range p {
			if !op.Pending || op.Input.Kind != Get {
				kept = append(kept, op)
			}
		}
		switch Check(KV, kept, maxStepsPerKey) {
		case Violation:
			return Violation, kept
		case GaveUp:
			result, part = GaveUp, kept
		}
	}
	return result, part
}

// FormatKV renders an operation for failure reports.
func FormatKV(op KVOperation) string {
	in, out := op.Input, op.Output
	var call, ans string
	switch in.Kind {
	case Get:
		call = fmt.Sprintf("get %s", in.Key)
		ans = fmt.Sprintf("%q", out.Value)
		if !out.Found {
			ans = "absent"
		}
	case Put:
		call, ans = fmt.Sprintf("put %s=%q", in.Key, in.Value), "ok"
	case Delete:
		call, ans = fmt.Sprintf("delete %s", in.Key), fmt.Sprintf("existed=%t", out.OK)
	case CAS:
		exp := fmt.Sprintf("%q", in.Expect)
		if in.ExpectAbsent {
			exp = "absent"
		}
		call = fmt.Sprintf("cas %s %s->%q", in.Key, exp, in.Value)
		ans = fmt.Sprintf("swapped=%t", out.OK)
		if !out.OK {
			ans += fmt.Sprintf(" saw found=%t %q", out.Found, out.Value)
		}
	}
	if op.Pending {
		return fmt.Sprintf("[%d, ?] client %d: %s -> unknown", op.Call, op.Client, call)
	}
	return fmt.Sprintf("[%d, %d] client %d: %s -> %s", op.Call, op.Return, op.Client, call, ans)
}
