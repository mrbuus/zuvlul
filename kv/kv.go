// Package kv is the replicated state machine: a string-to-bytes map plus the
// client sessions that make retried commands take effect exactly once.
//
// Apply is deterministic, so replicas that apply the same log hold the same
// state, including which sessions exist and what they last answered.
package kv

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"maps"
	"slices"

	"github.com/mrbuus/zuvlul/raft"
)

// Op is a command code.
type Op uint8

const (
	// OpRegister opens a session. Its ID is the log index of the command.
	OpRegister Op = iota + 1
	OpPut
	OpDelete
	OpCAS
)

// Size limits, enforced before a command enters the log.
const (
	MaxKey   = 1 << 10
	MaxValue = 1 << 20
)

// DefaultMaxSessions bounds the session table. When it is full the session
// that has been idle longest, measured in log positions, is dropped.
const DefaultMaxSessions = 4096

// Command is one state change.
type Command struct {
	Op Op
	// Session and Seq identify the command across retries. A client uses each
	// Seq once, in increasing order, with one command outstanding at a time.
	// Session 0 opts out: such a command may be applied twice if retried.
	Session uint64
	Seq     uint64
	Key     string
	Value   []byte
	// CAS writes Value only if the key currently holds Expect, or, when
	// ExpectAbsent is set, only if the key does not exist.
	Expect       []byte
	ExpectAbsent bool
}

// Result is the outcome of a command or a read.
type Result struct {
	Session uint64 `json:"session,omitempty"` // Register
	// OK: Put always; Delete if the key existed; CAS if it wrote.
	OK bool `json:"ok"`
	// Found and Value describe the key as read, or as seen by a failed CAS.
	Found bool   `json:"found"`
	Value []byte `json:"value,omitempty"`
	// Err is a deterministic refusal; the command had no effect.
	Err Refusal `json:"err,omitempty"`
}

// Refusal is a reason why Apply did nothing.
type Refusal uint8

const (
	// ErrNone means the command was executed (now or on an earlier try).
	ErrNone Refusal = iota
	// ErrSessionExpired: unknown session. If this command was sent before, it
	// may have been applied before the session was dropped.
	ErrSessionExpired
	// ErrStaleSeq: a newer command of the same session was already applied.
	ErrStaleSeq
)

func (r Refusal) Error() string {
	return [...]string{"ok", "session expired", "stale sequence number"}[r]
}

// Validate checks the limits.
func (c *Command) Validate() error {
	switch {
	case c.Op < OpRegister || c.Op > OpCAS:
		return errors.New("kv: unknown operation")
	case c.Op == OpRegister:
		return nil
	case c.Key == "":
		return errors.New("kv: empty key")
	case len(c.Key) > MaxKey:
		return fmt.Errorf("kv: key longer than %d bytes", MaxKey)
	case len(c.Value) > MaxValue || len(c.Expect) > MaxValue:
		return fmt.Errorf("kv: value longer than %d bytes", MaxValue)
	}
	return nil
}

// Encode serialises the command for the log.
func (c *Command) Encode() []byte {
	b := make([]byte, 0, 32+len(c.Key)+len(c.Value)+len(c.Expect))
	b = append(b, byte(c.Op), boolByte(c.ExpectAbsent))
	b = binary.AppendUvarint(b, c.Session)
	b = binary.AppendUvarint(b, c.Seq)
	b = raft.AppendBytes(b, []byte(c.Key))
	b = raft.AppendBytes(b, c.Value)
	return raft.AppendBytes(b, c.Expect)
}

// DecodeCommand reverses Encode.
func DecodeCommand(b []byte) (Command, error) {
	d := raft.NewDecoder(b)
	c := Command{Op: Op(d.Byte()), ExpectAbsent: d.Byte() != 0, Session: d.Uint(), Seq: d.Uint(),
		Key: string(d.Bytes()), Value: d.Bytes(), Expect: d.Bytes()}
	return c, d.Err()
}

func boolByte(b bool) byte {
	if b {
		return 1
	}
	return 0
}

type session struct {
	seq      uint64
	result   Result
	lastUsed uint64
}

// Store is the state machine. It is not safe for concurrent use.
type Store struct {
	data        map[string][]byte
	sessions    map[uint64]*session
	maxSessions int
	noDedup     bool
}

// New returns an empty store. maxSessions must be equal on all replicas.
func New(maxSessions int) *Store {
	if maxSessions <= 0 {
		maxSessions = DefaultMaxSessions
	}
	return &Store{data: map[string][]byte{}, sessions: map[uint64]*session{}, maxSessions: maxSessions}
}

// DisableDedup breaks exactly-once semantics, for tests that check that the
// linearizability checker notices.
func (s *Store) DisableDedup() { s.noDedup = true }

// Get reads the local state.
func (s *Store) Get(key string) Result {
	v, ok := s.data[key]
	return Result{OK: true, Found: ok, Value: v}
}

// Len is the number of keys.
func (s *Store) Len() int { return len(s.data) }

// Apply executes the command found at a log index.
func (s *Store) Apply(index uint64, c Command) Result {
	if c.Op == OpRegister {
		if len(s.sessions) >= s.maxSessions {
			s.evict()
		}
		s.sessions[index] = &session{lastUsed: index}
		return Result{OK: true, Session: index}
	}
	if c.Session == 0 || s.noDedup {
		return s.execute(c)
	}
	ses := s.sessions[c.Session]
	switch {
	case ses == nil:
		return Result{Err: ErrSessionExpired}
	case c.Seq < ses.seq:
		return Result{Err: ErrStaleSeq}
	}
	ses.lastUsed = index
	if c.Seq > ses.seq {
		ses.seq, ses.result = c.Seq, s.execute(c)
	}
	return ses.result
}

func (s *Store) evict() {
	var victim, oldest uint64
	for id, ses := range s.sessions {
		// lastUsed values are distinct log indexes, so there are no ties and
		// map order does not matter.
		if victim == 0 || ses.lastUsed < oldest {
			victim, oldest = id, ses.lastUsed
		}
	}
	delete(s.sessions, victim)
}

func (s *Store) execute(c Command) Result {
	cur, found := s.data[c.Key]
	switch c.Op {
	case OpPut:
		s.data[c.Key] = c.Value
		return Result{OK: true}
	case OpDelete:
		delete(s.data, c.Key)
		return Result{OK: found}
	case OpCAS:
		match := found && !c.ExpectAbsent && string(cur) == string(c.Expect)
		if match || (!found && c.ExpectAbsent) {
			s.data[c.Key] = c.Value
			return Result{OK: true}
		}
		return Result{Found: found, Value: cur}
	}
	return Result{}
}

// Snapshot serialises the whole state; equal states give equal bytes.
func (s *Store) Snapshot() []byte {
	b := binary.AppendUvarint(nil, uint64(len(s.data)))
	for _, k := range slices.Sorted(maps.Keys(s.data)) {
		b = raft.AppendBytes(b, []byte(k))
		b = raft.AppendBytes(b, s.data[k])
	}
	for _, id := range slices.Sorted(maps.Keys(s.sessions)) {
		ses := s.sessions[id]
		b = binary.AppendUvarint(b, id)
		b = binary.AppendUvarint(b, ses.seq)
		b = binary.AppendUvarint(b, ses.lastUsed)
		b = append(b, boolByte(ses.result.OK), boolByte(ses.result.Found))
		b = raft.AppendBytes(b, ses.result.Value)
	}
	return b
}

// Restore replaces the state with a snapshot. Empty input is the empty state.
func (s *Store) Restore(b []byte) error {
	data, sessions := map[string][]byte{}, map[uint64]*session{}
	if len(b) > 0 {
		d := raft.NewDecoder(b)
		n := d.Uint()
		for ; n > 0 && d.More(); n-- {
			k := string(d.Bytes())
			data[k] = d.Bytes()
		}
		if n > 0 {
			return errors.New("kv: snapshot ends early")
		}
		for d.More() {
			id := d.Uint()
			ses := &session{seq: d.Uint(), lastUsed: d.Uint()}
			ses.result = Result{OK: d.Byte() != 0, Found: d.Byte() != 0, Value: d.Bytes()}
			sessions[id] = ses
		}
		if err := d.Err(); err != nil {
			return fmt.Errorf("kv: snapshot: %w", err)
		}
	}
	s.data, s.sessions = data, sessions
	return nil
}

// Digest is a hash of the whole state, for comparing replicas.
func (s *Store) Digest() uint64 {
	h := fnv.New64a()
	h.Write(s.Snapshot())
	return h.Sum64()
}
