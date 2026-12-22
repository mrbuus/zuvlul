// Package replica joins the three deterministic parts, consensus (raft),
// storage (wal) and state machine (kv), into one server without goroutines,
// clocks or sockets. The production server and the simulator both drive this
// type, so the code tested under simulated faults is the code that runs.
package replica

import (
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/mrbuus/zuvlul/kv"
	"github.com/mrbuus/zuvlul/raft"
	"github.com/mrbuus/zuvlul/wal"
)

// Errors delivered in replies.
var (
	// ErrNotLeader: the request was refused and had no effect.
	ErrNotLeader = raft.ErrNotLeader
	// ErrLost: leadership moved and another entry took this one's place in
	// the log. The command had no effect.
	ErrLost = errors.New("replica: command was overwritten by a new leader")
	// ErrUnknown: this server can no longer tell whether the command commits.
	ErrUnknown = errors.New("replica: outcome unknown")
)

// Config configures a Replica.
type Config struct {
	Raft raft.Config
	// Bootstrap is the founding member list, used only on an empty disk. A
	// server that will be added to a running cluster leaves it empty.
	Bootstrap []raft.Member
	// SnapshotEvery is how many applied entries trigger a checkpoint.
	SnapshotEvery uint64
	MaxSessions   int
	Faults        Faults
}

// Faults breaks rules on purpose, for tests of the tests.
type Faults struct {
	StaleReads bool // serve reads from local state on any server
	NoDedup    bool // ignore client sessions
}

// Reply answers one request.
type Reply struct {
	ID     uint64
	Result kv.Result
	Err    error
}

// Output is what the caller must deliver after Process.
type Output struct {
	Messages  []raft.Message
	Replies   []Reply
	Committed []raft.Entry // for observers; already applied
}

type waiting struct {
	id, term uint64
}

type read struct {
	id  uint64
	key string
}

// Replica is one server. It is not safe for concurrent use.
type Replica struct {
	cfg   Config
	node  *raft.Node
	store *wal.Store
	sm    *kv.Store
	torn  int

	applied     uint64
	snapshotted uint64
	proposals   map[uint64]waiting // by log index
	newReads    []read
	readBatch   uint64
	reads       map[uint64][]read // by batch
	replies     []Reply
	err         error
}

// Open recovers a server from fs, or initialises an empty one.
func Open(cfg Config, fs wal.FS) (*Replica, error) {
	if cfg.SnapshotEvery == 0 {
		cfg.SnapshotEvery = 10000
	}
	store, st, found, err := wal.Open(fs)
	if err != nil {
		return nil, err
	}
	if !found {
		st.Snapshot = raft.Snapshot{Members: raft.SortMembers(cfg.Bootstrap)}
		if err := store.Checkpoint(st.HardState, st.Snapshot, nil); err != nil {
			return nil, err
		}
	}
	node, err := raft.New(cfg.Raft, st.HardState, st.Snapshot, st.Entries)
	if err != nil {
		return nil, err
	}
	sm := kv.New(cfg.MaxSessions)
	if cfg.Faults.NoDedup {
		sm.DisableDedup()
	}
	if err := sm.Restore(st.Snapshot.Data); err != nil {
		return nil, err
	}
	return &Replica{cfg: cfg, node: node, store: store, sm: sm, torn: st.TornBytes,
		applied: st.Snapshot.Index, snapshotted: st.Snapshot.Index,
		proposals: map[uint64]waiting{}, reads: map[uint64][]read{}}, nil
}

// Tick advances time.
func (r *Replica) Tick() { r.node.Tick() }

// Step feeds in a message from a peer.
func (r *Replica) Step(m raft.Message) { r.node.Step(m) }

// Submit proposes a command. The reply with this id comes from Process, now
// or later; if leadership is lost it may never come before a new leader is
// known, so callers need their own timeout.
func (r *Replica) Submit(id uint64, c kv.Command) {
	if err := c.Validate(); err != nil {
		r.replies = append(r.replies, Reply{ID: id, Err: err})
		return
	}
	r.track(id)(r.node.Propose(c.Encode()))
}

// AddMember and RemoveMember change the cluster; the reply arrives when the
// new configuration is committed.
func (r *Replica) AddMember(id uint64, m raft.Member) { r.track(id)(r.node.AddMember(m)) }

// RemoveMember removes a server from the cluster.
func (r *Replica) RemoveMember(id, member uint64) { r.track(id)(r.node.RemoveMember(member)) }

func (r *Replica) track(id uint64) func(index, term uint64, err error) {
	return func(index, term uint64, err error) {
		if err != nil {
			r.replies = append(r.replies, Reply{ID: id, Err: err})
			return
		}
		if w, ok := r.proposals[index]; ok { // an overwritten earlier proposal
			r.replies = append(r.replies, Reply{ID: w.id, Err: ErrLost})
		}
		r.proposals[index] = waiting{id, term}
	}
}

// Read asks for a linearizable read.
func (r *Replica) Read(id uint64, key string) {
	if r.cfg.Faults.StaleReads {
		r.replies = append(r.replies, Reply{ID: id, Result: r.sm.Get(key)})
		return
	}
	r.newReads = append(r.newReads, read{id, key})
}

// Process persists, applies and collects everything pending. An error means
// the disk failed; the replica must then be thrown away and reopened, and
// none of the promises in this round have been sent.
func (r *Replica) Process() (Output, error) {
	if r.err != nil {
		return Output{}, r.err
	}
	// All reads since the last round share one leadership check.
	if len(r.newReads) > 0 {
		r.readBatch++
		if err := r.node.ReadIndex(r.readBatch); err != nil {
			r.failReads(r.newReads, err)
		} else {
			r.reads[r.readBatch] = r.newReads
		}
		r.newReads = nil
	}
	rd := r.node.Ready()
	if err := r.persist(rd); err != nil {
		r.err = err
		return Output{}, err
	}
	if rd.Snapshot != nil {
		if err := r.sm.Restore(rd.Snapshot.Data); err != nil {
			r.err = err
			return Output{}, err
		}
		r.applied, r.snapshotted = rd.Snapshot.Index, rd.Snapshot.Index
		for _, index := range slices.Sorted(maps.Keys(r.proposals)) {
			if w := r.proposals[index]; index <= r.applied {
				delete(r.proposals, index)
				r.replies = append(r.replies, Reply{ID: w.id, Err: ErrUnknown})
			}
		}
	}
	for _, e := range rd.Committed {
		if err := r.apply(e); err != nil {
			r.err = err
			return Output{}, err
		}
	}
	// The commit index of a read never exceeds what this round applied.
	for _, rs := range rd.Reads {
		if rs.Index > r.applied {
			panic(fmt.Sprintf("replica: read at %d but applied only %d", rs.Index, r.applied))
		}
		for _, q := range r.reads[rs.ID] {
			r.replies = append(r.replies, Reply{ID: q.id, Result: r.sm.Get(q.key)})
		}
		delete(r.reads, rs.ID)
	}
	if r.node.Role() != raft.Leader && len(r.reads) > 0 {
		for _, b := range slices.Sorted(maps.Keys(r.reads)) {
			r.failReads(r.reads[b], ErrNotLeader)
		}
		clear(r.reads)
	}
	if r.applied-r.snapshotted >= r.cfg.SnapshotEvery {
		if err := r.checkpoint(); err != nil {
			r.err = err
			return Output{}, err
		}
	}
	out := Output{Messages: rd.Messages, Replies: r.replies, Committed: rd.Committed}
	r.replies = nil
	return out, nil
}

func (r *Replica) failReads(qs []read, err error) {
	for _, q := range qs {
		r.replies = append(r.replies, Reply{ID: q.id, Err: err})
	}
}

func (r *Replica) persist(rd raft.Ready) error {
	if rd.Snapshot != nil {
		return r.store.Checkpoint(r.node.HardState(), *rd.Snapshot, rd.Entries)
	}
	return r.store.Append(rd.HardState, rd.Entries)
}

func (r *Replica) apply(e raft.Entry) error {
	if e.Index != r.applied+1 {
		panic(fmt.Sprintf("replica: applying %d after %d", e.Index, r.applied))
	}
	res := kv.Result{OK: true}
	if e.Type == raft.EntryNormal {
		c, err := kv.DecodeCommand(e.Data)
		if err != nil {
			return fmt.Errorf("replica: entry %d: %w", e.Index, err)
		}
		res = r.sm.Apply(e.Index, c)
	}
	r.applied = e.Index
	if w, ok := r.proposals[e.Index]; ok {
		delete(r.proposals, e.Index)
		if w.term == e.Term {
			r.replies = append(r.replies, Reply{ID: w.id, Result: res})
		} else {
			r.replies = append(r.replies, Reply{ID: w.id, Err: ErrLost})
		}
	}
	return nil
}

func (r *Replica) checkpoint() error {
	snap, err := r.node.Compact(r.applied, r.sm.Snapshot())
	if err != nil {
		return err
	}
	r.snapshotted = r.applied
	return r.store.Checkpoint(r.node.HardState(), snap, r.node.EntriesAfter(snap.Index))
}

// Forget drops a pending proposal whose caller has given up.
func (r *Replica) Forget(id uint64) {
	for index, w := range r.proposals {
		if w.id == id {
			delete(r.proposals, index)
		}
	}
}

// Node gives read access to the consensus state.
func (r *Replica) Node() *raft.Node { return r.node }

// State gives read access to the state machine.
func (r *Replica) State() *kv.Store { return r.sm }

// Applied is the last applied log index.
func (r *Replica) Applied() uint64 { return r.applied }

// TornBytes is how much of an unfinished write recovery removed.
func (r *Replica) TornBytes() int { return r.torn }

// LogBytes is the size of the write-ahead log file.
func (r *Replica) LogBytes() int64 { return r.store.Size() }

// Close releases the storage.
func (r *Replica) Close() error { return r.store.Close() }
