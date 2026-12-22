package kv

import (
	"reflect"
	"strings"
	"testing"
)

func TestOperations(t *testing.T) {
	s := New(0)
	val := func(v string) []byte { return []byte(v) }
	steps := []struct {
		c    Command
		want Result
	}{
		{Command{Op: OpDelete, Key: "k"}, Result{}},
		{Command{Op: OpCAS, Key: "k", Expect: val("x"), Value: val("y")}, Result{}},
		{Command{Op: OpCAS, Key: "k", ExpectAbsent: true, Value: val("a")}, Result{OK: true}},
		{Command{Op: OpCAS, Key: "k", ExpectAbsent: true, Value: val("b")}, Result{Found: true, Value: val("a")}},
		{Command{Op: OpCAS, Key: "k", Expect: val("a"), Value: nil}, Result{OK: true}},
		// An empty value is present, which differs from absent.
		{Command{Op: OpCAS, Key: "k", ExpectAbsent: true, Value: val("b")}, Result{Found: true}},
		{Command{Op: OpCAS, Key: "k", Expect: nil, Value: val("c")}, Result{OK: true}},
		{Command{Op: OpPut, Key: "k", Value: val("d")}, Result{OK: true}},
		{Command{Op: OpDelete, Key: "k"}, Result{OK: true}},
	}
	for i, st := range steps {
		if got := s.Apply(uint64(i+1), st.c); !reflect.DeepEqual(got, st.want) {
			t.Errorf("step %d: got %+v, want %+v", i, got, st.want)
		}
	}
}

func TestExactlyOnce(t *testing.T) {
	s := New(0)
	id := s.Apply(7, Command{Op: OpRegister}).Session
	if id != 7 {
		t.Fatalf("session %d", id)
	}
	cas := Command{Op: OpCAS, Session: id, Seq: 1, Key: "k", ExpectAbsent: true, Value: []byte("a")}
	if r := s.Apply(8, cas); !r.OK {
		t.Fatal(r)
	}
	// The retry must repeat the first answer, also after a snapshot, although
	// executing it again would fail.
	s2 := New(0)
	if err := s2.Restore(s.Snapshot()); err != nil {
		t.Fatal(err)
	}
	for _, st := range []*Store{s, s2} {
		if r := st.Apply(9, cas); !r.OK {
			t.Errorf("retry: %+v", r)
		}
	}
	s.Apply(10, Command{Op: OpPut, Session: id, Seq: 2, Key: "k", Value: []byte("b")})
	if r := s.Apply(11, cas); r.Err != ErrStaleSeq {
		t.Errorf("late duplicate: %+v", r)
	}
	if r := s.Apply(12, Command{Op: OpPut, Session: 99, Seq: 1, Key: "k"}); r.Err != ErrSessionExpired {
		t.Errorf("unknown session: %+v", r)
	}
	if got := s.Get("k"); string(got.Value) != "b" {
		t.Errorf("value %q", got.Value)
	}
}

func TestSessionEviction(t *testing.T) {
	s := New(2)
	s.Apply(1, Command{Op: OpRegister})
	s.Apply(2, Command{Op: OpRegister})
	s.Apply(3, Command{Op: OpPut, Session: 1, Seq: 1, Key: "k"}) // 1 is now the fresher one
	s.Apply(4, Command{Op: OpRegister})
	if r := s.Apply(5, Command{Op: OpPut, Session: 2, Seq: 1, Key: "k"}); r.Err != ErrSessionExpired {
		t.Errorf("idle session survived: %+v", r)
	}
	if r := s.Apply(6, Command{Op: OpPut, Session: 1, Seq: 2, Key: "k"}); !r.OK {
		t.Errorf("busy session was dropped: %+v", r)
	}
}

func TestSnapshotRoundTrip(t *testing.T) {
	s := New(0)
	s.Apply(1, Command{Op: OpRegister})
	for i, k := range []string{"b", "a", "c"} {
		s.Apply(uint64(i+2), Command{Op: OpPut, Session: 1, Seq: uint64(i + 1), Key: k, Value: []byte(k + k)})
	}
	b := s.Snapshot()
	r := New(0)
	if err := r.Restore(b); err != nil {
		t.Fatal(err)
	}
	if r.Digest() != s.Digest() || r.Len() != 3 {
		t.Error("restored state differs")
	}
	for i := 1; i < len(b); i++ {
		New(0).Restore(b[:i]) // must not panic
	}
}

func TestCommandCodecAndLimits(t *testing.T) {
	c := Command{Op: OpCAS, Session: 5, Seq: 6, Key: "k", Value: []byte("v"), Expect: []byte("e"), ExpectAbsent: true}
	got, err := DecodeCommand(c.Encode())
	if err != nil || !reflect.DeepEqual(got, c) {
		t.Errorf("got %+v, %v", got, err)
	}
	for _, bad := range []Command{{}, {Op: OpPut}, {Op: 9, Key: "k"}, {Op: OpPut, Key: strings.Repeat("k", MaxKey+1)},
		{Op: OpPut, Key: "k", Value: make([]byte, MaxValue+1)}} {
		if bad.Validate() == nil {
			t.Errorf("accepted op %d with key of %d bytes", bad.Op, len(bad.Key))
		}
	}
}
