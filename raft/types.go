// Package raft implements the Raft consensus algorithm as a pure state
// machine. A Node never starts a goroutine, reads a clock, touches a disk or
// opens a socket: time arrives through Tick, messages through Step, and every
// side effect it wants is described by the value returned from Ready.
//
// The same inputs in the same order always give the same outputs, which is
// what lets the simulator in package sim replay a failure from its seed.
package raft

import (
	"errors"
	"slices"
)

// None is the "no node" ID. Real node IDs start at 1.
const None uint64 = 0

// Role is the part a node currently plays.
type Role uint8

// The four roles. PreCandidate is the pre-vote phase of Ongaro's thesis (9.6).
const (
	Follower Role = iota
	PreCandidate
	Candidate
	Leader
)

func (r Role) String() string {
	return [...]string{"follower", "pre-candidate", "candidate", "leader"}[r]
}

// EntryType says how a log entry is to be interpreted.
type EntryType uint8

const (
	// EntryNormal carries an opaque state machine command.
	EntryNormal EntryType = iota
	// EntryNoop is what a new leader appends so it can commit in its own term.
	EntryNoop
	// EntryConfig carries a complete encoded member list.
	EntryConfig
)

// Entry is one slot of the replicated log.
type Entry struct {
	Index uint64
	Term  uint64
	Type  EntryType
	Data  []byte
}

// Member is one voting server. The addresses are opaque to this package.
type Member struct {
	ID         uint64 `json:"id"`
	PeerAddr   string `json:"peer_addr"`
	ClientAddr string `json:"client_addr"`
}

// HardState must be on stable storage before any message is sent.
type HardState struct {
	Term uint64
	Vote uint64
}

// Snapshot replaces the log up to and including Index.
type Snapshot struct {
	Index   uint64
	Term    uint64
	Members []Member
	Data    []byte
}

// MessageType enumerates the RPCs. Requests and responses are independent
// one-way messages, so the network may lose, repeat and reorder them freely.
type MessageType uint8

const (
	MsgPreVote MessageType = iota + 1
	MsgPreVoteResp
	MsgVote
	MsgVoteResp
	MsgAppend
	MsgAppendResp
	MsgHeartbeat
	MsgHeartbeatResp
	MsgSnapshot
)

func (t MessageType) String() string {
	if t < MsgPreVote || t > MsgSnapshot {
		return "invalid"
	}
	return [...]string{"PreVote", "PreVoteResp", "Vote", "VoteResp", "Append",
		"AppendResp", "Heartbeat", "HeartbeatResp", "Snapshot"}[t-1]
}

// Message is the union of all RPCs.
type Message struct {
	Type MessageType
	From uint64
	To   uint64
	// Term is the sender's term, except in PreVote and in granted
	// PreVoteResp, where it is the term the candidate would move to.
	Term uint64
	// Index and LogTerm: for votes the candidate's last entry; for Append the
	// entry before Entries; for AppendResp the acknowledged index, or the
	// refused previous index when Reject is set.
	Index   uint64
	LogTerm uint64
	Commit  uint64
	Entries []Entry
	Reject  bool
	// HintIndex and HintTerm let a leader skip whole conflicting terms.
	HintIndex uint64
	HintTerm  uint64
	// ReadSeq ties a heartbeat round to the reads waiting for it.
	ReadSeq  uint64
	Snapshot *Snapshot
}

// ReadState says that the read registered under ID may be served once the
// state machine has applied Index.
type ReadState struct {
	ID    uint64
	Index uint64
}

// Ready lists the work a Node wants done. The caller must, in this order:
//
//  1. make Snapshot, HardState and Entries durable (one fsync for all is fine);
//  2. restore the state machine from Snapshot, then apply Committed;
//  3. send Messages.
//
// Messages promise things (votes, acknowledgements) that are only true after
// step 1, so sending them earlier breaks safety. All of it must be finished
// before Ready is called again.
type Ready struct {
	HardState *HardState
	Snapshot  *Snapshot
	// Entries replace the stable log from Entries[0].Index onwards.
	Entries   []Entry
	Committed []Entry
	Messages  []Message
	Reads     []ReadState
}

// Empty reports whether there is nothing to do.
func (r *Ready) Empty() bool {
	return r.HardState == nil && r.Snapshot == nil && len(r.Entries) == 0 &&
		len(r.Committed) == 0 && len(r.Messages) == 0 && len(r.Reads) == 0
}

// Errors returned by proposals. In all cases nothing was appended.
var (
	ErrNotLeader      = errors.New("raft: not the leader")
	ErrBusy           = errors.New("raft: too many uncommitted entries")
	ErrNotReady       = errors.New("raft: leader has not committed in its term yet")
	ErrConfigInFlight = errors.New("raft: previous membership change not committed")
	ErrBadConfig      = errors.New("raft: invalid membership change")
)

// Faults switches off individual safety rules. It exists only so the tests can
// show that the simulator notices when a rule is missing.
type Faults struct {
	CommitAnyTerm     bool // commit old-term entries by counting replicas (Figure 8)
	VoteTwice         bool // forget the vote already cast in this term
	VoteForStaleLog   bool // skip the up-to-date check
	ReadWithoutQuorum bool // answer ReadIndex without confirming leadership
}

// Config holds the parameters of a Node. Zero fields get defaults.
type Config struct {
	ID uint64
	// ElectionTicks is the minimum election timeout; each timeout is drawn
	// uniformly from [ElectionTicks, 2*ElectionTicks).
	ElectionTicks  int
	HeartbeatTicks int
	// SnapshotTicks is how long to wait for a snapshot before sending it again.
	SnapshotTicks int
	// MaxBatchBytes bounds the entry payload of one Append.
	MaxBatchBytes int
	// MaxInflight bounds entries sent to one follower but not acknowledged.
	MaxInflight uint64
	// MaxUncommitted and MaxUncommittedBytes bound the leader's uncommitted
	// tail, which would otherwise grow without end while a majority is away.
	// One entry is always admitted, whatever its size.
	MaxUncommitted      uint64
	MaxUncommittedBytes int
	// TrailingEntries are kept in memory after compaction so that a slightly
	// slow follower does not need a whole snapshot.
	TrailingEntries uint64
	// Seed feeds the election timeout generator.
	Seed   uint64
	Faults Faults
}

func (c *Config) setDefaults() {
	def := func(p *int, v int) {
		if *p == 0 {
			*p = v
		}
	}
	defU := func(p *uint64, v uint64) {
		if *p == 0 {
			*p = v
		}
	}
	def(&c.ElectionTicks, 10)
	def(&c.HeartbeatTicks, 2)
	def(&c.SnapshotTicks, 10*c.ElectionTicks)
	def(&c.MaxBatchBytes, 1<<20)
	defU(&c.MaxInflight, 4096)
	defU(&c.MaxUncommitted, 16384)
	def(&c.MaxUncommittedBytes, 64<<20)
	defU(&c.TrailingEntries, 1024)
}

func hasMember(ms []Member, id uint64) bool {
	return slices.ContainsFunc(ms, func(m Member) bool { return m.ID == id })
}

// SortMembers returns a copy ordered by ID, the canonical form.
func SortMembers(ms []Member) []Member {
	out := slices.Clone(ms)
	slices.SortFunc(out, func(a, b Member) int {
		switch {
		case a.ID < b.ID:
			return -1
		case a.ID > b.ID:
			return 1
		}
		return 0
	})
	return out
}
