package raft

import (
	"bytes"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"
)

// cluster is a tiny synchronous harness: perfect storage, manual delivery.
type cluster struct {
	t       *testing.T
	nodes   map[uint64]*Node
	inbox   []Message
	drop    func(Message) bool
	applied map[uint64][]Entry
	reads   map[uint64][]ReadState
}

func members(ids ...uint64) []Member {
	var ms []Member
	for _, id := range ids {
		ms = append(ms, Member{ID: id})
	}
	return ms
}

func newCluster(t *testing.T, cfg Config, ids ...uint64) *cluster {
	c := &cluster{t: t, nodes: map[uint64]*Node{}, applied: map[uint64][]Entry{}, reads: map[uint64][]ReadState{}}
	for _, id := range ids {
		c.add(cfg, id, members(ids...))
	}
	return c
}

func (c *cluster) add(cfg Config, id uint64, ms []Member) {
	cfg.ID, cfg.Seed = id, id
	n, err := New(cfg, HardState{}, Snapshot{Members: ms}, nil)
	if err != nil {
		c.t.Fatal(err)
	}
	c.nodes[id] = n
}

func (c *cluster) collect() {
	for id := uint64(1); id <= 9; id++ {
		n := c.nodes[id]
		if n == nil {
			continue
		}
		rd := n.Ready()
		c.applied[id] = append(c.applied[id], rd.Committed...)
		c.reads[id] = append(c.reads[id], rd.Reads...)
		for _, m := range rd.Messages {
			if c.drop == nil || !c.drop(m) {
				c.inbox = append(c.inbox, m)
			}
		}
	}
}

// run delivers messages until the network is quiet.
func (c *cluster) run() {
	c.collect()
	for i := 0; len(c.inbox) > 0; i++ {
		if i > 100000 {
			c.t.Fatal("network never goes quiet")
		}
		m := c.inbox[0]
		c.inbox = c.inbox[1:]
		c.nodes[m.To].Step(m)
		c.collect()
	}
}

func (c *cluster) elect(id uint64) *Node {
	n := c.nodes[id]
	for _, o := range c.nodes {
		if o != n {
			o.leader, o.elapsed = None, 0 // as if the old leader was forgotten
			if o.role == Leader {
				o.becomeFollower(o.term, None)
			}
		}
	}
	for n.role == Follower {
		n.Tick()
	}
	c.run()
	return n
}

func (c *cluster) tick(times int) {
	for range times {
		for id := uint64(1); id <= 9; id++ {
			if n := c.nodes[id]; n != nil {
				n.Tick()
			}
		}
		c.run()
	}
}

func isolate(ids ...uint64) func(Message) bool {
	return func(m Message) bool { return slices.Contains(ids, m.From) || slices.Contains(ids, m.To) }
}

func (c *cluster) data(id uint64) []string {
	var out []string
	for _, e := range c.applied[id] {
		if e.Type == EntryNormal {
			out = append(out, string(e.Data))
		}
	}
	return out
}

func propose(t *testing.T, n *Node, s string) uint64 {
	t.Helper()
	i, _, err := n.Propose([]byte(s))
	if err != nil {
		t.Fatal(err)
	}
	return i
}

func TestElectionAndReplication(t *testing.T) {
	c := newCluster(t, Config{}, 1, 2, 3)
	l := c.elect(1)
	if l.role != Leader || l.term != 1 {
		t.Fatalf("node 1 is %v in term %d", l.role, l.term)
	}
	propose(t, l, "a")
	propose(t, l, "b")
	c.run()
	for id := uint64(1); id <= 3; id++ {
		if got := c.data(id); !slices.Equal(got, []string{"a", "b"}) {
			t.Errorf("node %d applied %v", id, got)
		}
		if c.nodes[id].leader != 1 {
			t.Errorf("node %d thinks %d leads", id, c.nodes[id].leader)
		}
	}
	if _, _, err := c.nodes[2].Propose(nil); !errors.Is(err, ErrNotLeader) {
		t.Errorf("follower accepted a proposal: %v", err)
	}
}

func TestSingleServerCommitsAlone(t *testing.T) {
	c := newCluster(t, Config{}, 1)
	c.tick(25)
	propose(t, c.nodes[1], "x")
	if err := c.nodes[1].ReadIndex(9); err != nil {
		t.Fatal(err)
	}
	c.run()
	if len(c.data(1)) != 1 || len(c.reads[1]) != 1 {
		t.Errorf("applied %v, reads %v", c.data(1), c.reads[1])
	}
}

// TestPreVote: a server that was cut off must not depose a healthy leader.
func TestPreVote(t *testing.T) {
	c := newCluster(t, Config{}, 1, 2, 3)
	c.elect(1)
	c.drop = isolate(3)
	c.tick(200)
	if c.nodes[3].term != 1 {
		t.Errorf("isolated node raised its term to %d", c.nodes[3].term)
	}
	c.drop = nil
	c.tick(30)
	if c.nodes[1].role != Leader || c.nodes[1].term != 1 {
		t.Errorf("leader was disturbed: %v term %d", c.nodes[1].role, c.nodes[1].term)
	}
}

func TestIsolatedLeaderStepsDown(t *testing.T) {
	c := newCluster(t, Config{}, 1, 2, 3)
	c.elect(1)
	c.drop = isolate(1)
	c.tick(60)
	if c.nodes[1].role == Leader {
		t.Error("node 1 still leads without a majority")
	}
	if c.nodes[2].role != Leader && c.nodes[3].role != Leader {
		t.Error("the majority side has no leader")
	}
}

func TestStaleLogCannotWin(t *testing.T) {
	c := newCluster(t, Config{}, 1, 2, 3)
	l := c.elect(1)
	c.drop = isolate(3)
	propose(t, l, "committed without 3")
	c.run()
	c.drop = isolate(1)
	n := c.nodes[3]
	c.nodes[2].leader = None
	for range 100 {
		n.Tick()
		c.run()
	}
	if n.role == Leader {
		t.Error("a server without the committed entry became leader")
	}
}

func TestConflictingTailIsReplaced(t *testing.T) {
	c := newCluster(t, Config{}, 1, 2, 3)
	l := c.elect(1)
	c.drop = isolate(1)
	for i := range 20 {
		propose(t, l, fmt.Sprint("lost", i))
	}
	c.run()
	l2 := c.elect(2)
	propose(t, l2, "kept")
	c.run()
	c.drop = nil
	c.tick(10)
	if got := c.data(1); !slices.Equal(got, []string{"kept"}) {
		t.Errorf("old leader applied %v", got)
	}
	if c.nodes[1].log.last() != l2.log.last() {
		t.Errorf("logs differ: %d and %d", c.nodes[1].log.last(), l2.log.last())
	}
}

// TestFigure8 rebuilds the situation of Figure 8 in the paper. Server 1 holds
// an entry of term 2 and becomes leader of term 4. The entry reaches a
// majority but nothing of term 4 does. Server 5, with a term 3 entry, could
// still win and overwrite it, so it must not count as committed.
func figure8(t *testing.T, f Faults) *Node {
	n, err := New(Config{ID: 1, MaxBatchBytes: 1, Faults: f}, HardState{Term: 3},
		Snapshot{Members: members(1, 2, 3, 4, 5)},
		[]Entry{{Index: 1, Term: 1}, {Index: 2, Term: 2, Data: []byte("old")}})
	if err != nil {
		t.Fatal(err)
	}
	for n.role != PreCandidate {
		n.Tick()
	}
	n.Step(Message{Type: MsgPreVoteResp, From: 2, To: 1, Term: 4})
	n.Step(Message{Type: MsgPreVoteResp, From: 3, To: 1, Term: 4})
	n.Step(Message{Type: MsgVoteResp, From: 2, To: 1, Term: 4})
	n.Step(Message{Type: MsgVoteResp, From: 3, To: 1, Term: 4})
	if n.role != Leader || n.term != 4 {
		t.Fatalf("%v in term %d", n.role, n.term)
	}
	n.Ready()
	n.Step(Message{Type: MsgAppendResp, From: 2, To: 1, Term: 4, Index: 2})
	n.Step(Message{Type: MsgAppendResp, From: 3, To: 1, Term: 4, Index: 2})
	return n
}

func TestFigure8(t *testing.T) {
	n := figure8(t, Faults{})
	if n.log.committed != 0 {
		t.Fatalf("committed %d by counting replicas of an old term", n.log.committed)
	}
	n.Step(Message{Type: MsgAppendResp, From: 2, To: 1, Term: 4, Index: 3})
	n.Step(Message{Type: MsgAppendResp, From: 3, To: 1, Term: 4, Index: 3})
	if n.log.committed != 3 {
		t.Errorf("committed %d, want 3 once the term 4 entry has a majority", n.log.committed)
	}
	// The planted defect really is the behaviour this test forbids.
	if n := figure8(t, Faults{CommitAnyTerm: true}); n.log.committed != 2 {
		t.Errorf("faulty variant committed %d, want 2", n.log.committed)
	}
}

func TestReadIndex(t *testing.T) {
	c := newCluster(t, Config{}, 1, 2, 3)
	l := c.elect(1)
	propose(t, l, "a")
	c.run()
	if err := l.ReadIndex(1); err != nil {
		t.Fatal(err)
	}
	c.run()
	if want := []ReadState{{1, 2}}; !slices.Equal(c.reads[1], want) {
		t.Errorf("got %v, want %v", c.reads[1], want)
	}
	// Cut off, the leader still believes it leads but must not answer.
	c.drop = isolate(1)
	if err := l.ReadIndex(2); err != nil {
		t.Fatal(err)
	}
	c.run()
	if len(c.reads[1]) != 1 {
		t.Error("read confirmed without a majority")
	}
	if err := c.nodes[2].ReadIndex(3); !errors.Is(err, ErrNotLeader) {
		t.Errorf("follower: %v", err)
	}
}

func TestSnapshotCatchUp(t *testing.T) {
	c := newCluster(t, Config{TrailingEntries: 1}, 1, 2, 3)
	l := c.elect(1)
	c.drop = isolate(3)
	for i := range 50 {
		propose(t, l, fmt.Sprint(i))
	}
	c.run()
	if _, err := l.Compact(l.log.applied, []byte("state")); err != nil {
		t.Fatal(err)
	}
	propose(t, l, "after")
	c.run()
	c.drop = nil
	c.tick(20)
	n := c.nodes[3]
	if n.snap.Index != 51 || string(n.snap.Data) != "state" {
		t.Fatalf("node 3 has snapshot %d %q", n.snap.Index, n.snap.Data)
	}
	if got := c.data(3); !slices.Equal(got, []string{"after"}) {
		t.Errorf("after the snapshot node 3 applied %v", got)
	}
	if _, err := l.Compact(l.log.applied+1, nil); err == nil {
		t.Error("compaction past the applied index was allowed")
	}
}

func TestMembership(t *testing.T) {
	c := newCluster(t, Config{}, 1, 2, 3)
	l := c.elect(1)
	c.add(Config{}, 4, nil)
	if _, _, err := l.AddMember(Member{ID: 4}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := l.AddMember(Member{ID: 5}); !errors.Is(err, ErrConfigInFlight) {
		t.Errorf("second change while one is in flight: %v", err)
	}
	c.run()
	c.tick(5)
	if len(c.nodes[4].members()) != 4 || c.nodes[4].log.committed != l.log.committed {
		t.Fatalf("node 4 did not catch up: %+v", c.nodes[4].Status())
	}
	if _, _, err := l.AddMember(Member{ID: 4}); !errors.Is(err, ErrBadConfig) {
		t.Errorf("adding twice: %v", err)
	}
	// The leader removes itself and hands over by stepping down.
	if _, _, err := l.RemoveMember(1); err != nil {
		t.Fatal(err)
	}
	c.run()
	if l.role == Leader {
		t.Error("removed leader still leads")
	}
	c.tick(60)
	for id := uint64(2); id <= 4; id++ {
		if len(c.nodes[id].members()) != 3 {
			t.Errorf("node %d has members %v", id, c.nodes[id].members())
		}
	}
	if l.role != Follower {
		t.Errorf("removed node campaigns: %v", l.role)
	}
}

func TestUncommittedConfigIsRolledBack(t *testing.T) {
	c := newCluster(t, Config{}, 1, 2, 3)
	l := c.elect(1)
	c.drop = isolate(1)
	if _, _, err := l.RemoveMember(3); err != nil {
		t.Fatal(err)
	}
	c.run()
	if len(l.members()) != 2 {
		t.Fatal("a configuration takes effect when appended")
	}
	c.elect(2)
	c.drop = nil
	c.tick(10)
	if len(l.members()) != 3 {
		t.Errorf("node 1 kept the overwritten configuration: %v", l.members())
	}
}

func TestConfigChangeNeedsCommitInTerm(t *testing.T) {
	c := newCluster(t, Config{}, 1, 2, 3)
	c.drop = func(m Message) bool { return m.Type == MsgAppend }
	l := c.elect(1)
	if _, _, err := l.RemoveMember(3); !errors.Is(err, ErrNotReady) {
		t.Errorf("got %v", err)
	}
	if err := l.ReadIndex(1); !errors.Is(err, ErrNotReady) {
		t.Errorf("got %v", err)
	}
}

func TestBackpressure(t *testing.T) {
	c := newCluster(t, Config{MaxUncommitted: 4}, 1, 2, 3)
	l := c.elect(1)
	for range 4 {
		propose(t, l, "x")
	}
	if _, _, err := l.Propose(nil); !errors.Is(err, ErrBusy) {
		t.Errorf("got %v", err)
	}
	c.run()
	propose(t, l, "x")
}

func TestBackpressureCountsBytes(t *testing.T) {
	c := newCluster(t, Config{MaxUncommittedBytes: 10}, 1, 2, 3)
	l := c.elect(1)
	for range 3 {
		propose(t, l, "larger than the whole limit") // alone it must pass
		if _, _, err := l.Propose([]byte("x")); !errors.Is(err, ErrBusy) {
			t.Fatalf("got %v", err)
		}
		c.run()
	}
	propose(t, l, "12345")
	propose(t, l, "12345")
	c.run()
	if l.uncommitted != 0 {
		t.Errorf("%d bytes counted as uncommitted with an idle log", l.uncommitted)
	}
}

// TestHigherTermServerIsNotStuck: a server that comes back with a higher term
// refuses the leader's messages, yet its log is too old to win. The refusal
// must carry the term, so that the cluster moves past it.
func TestHigherTermServerIsNotStuck(t *testing.T) {
	c := newCluster(t, Config{}, 1, 2, 3)
	l := c.elect(1)
	c.drop = isolate(3)
	propose(t, l, "a")
	c.run()
	c.nodes[3].becomeFollower(9, None)
	c.drop = nil
	c.tick(80)
	if got := c.data(3); !slices.Equal(got, []string{"a"}) {
		t.Errorf("server 3 applied %v", got)
	}
	leaders := 0
	for _, n := range c.nodes {
		if n.role == Leader {
			leaders++
		}
		if n.term < 9 {
			t.Errorf("server %d is still in term %d", n.id, n.term)
		}
	}
	if leaders != 1 || c.nodes[3].role == Leader {
		t.Errorf("%d leaders, server 3 is %v", leaders, c.nodes[3].role)
	}
}

// TestLowerTermServerCanWin: the only server with the newest log has a lower
// term than the voters. Being refused must bring its term up, not block it.
func TestLowerTermServerCanWin(t *testing.T) {
	c := newCluster(t, Config{}, 1, 2, 3)
	l := c.elect(1)
	c.drop = isolate(3)
	propose(t, l, "a")
	c.run()
	c.drop = isolate(2) // servers 1 and 3 remain, and 3 is far ahead in terms
	c.nodes[3].becomeFollower(9, None)
	l.becomeFollower(l.term, None)
	c.tick(120)
	if l.role != Leader || l.term < 10 {
		t.Errorf("server 1 is %v in term %d", l.role, l.term)
	}
}

func TestDuplicateAndReorderedAppends(t *testing.T) {
	c := newCluster(t, Config{}, 1, 2, 3)
	l := c.elect(1)
	var kept []Message
	c.drop = func(m Message) bool {
		if m.Type == MsgAppend && m.To == 2 {
			kept = append(kept, m)
		}
		return false
	}
	for i := range 5 {
		propose(t, l, fmt.Sprint(i))
		c.run()
	}
	n := c.nodes[2]
	last, commit := n.log.last(), n.log.committed
	for _, m := range slices.Backward(kept) {
		n.Step(m)
	}
	if n.log.last() != last || n.log.committed != commit {
		t.Errorf("old messages changed the log: last %d -> %d, commit %d -> %d", last, n.log.last(), commit, n.log.committed)
	}
}

func sampleMessages() []Message {
	return []Message{
		{Type: MsgPreVote, From: 1, To: 2, Term: 3, Index: 4, LogTerm: 2},
		{Type: MsgAppend, From: 1, To: 2, Term: 9, Index: 7, LogTerm: 8, Commit: 6, Entries: []Entry{
			{Index: 8, Term: 9, Type: EntryNoop}, {Index: 9, Term: 9, Data: []byte("hello")},
			{Index: 10, Term: 9, Type: EntryConfig, Data: EncodeMembers([]Member{{1, "a:1", "b:2"}, {2, "", ""}})}}},
		{Type: MsgAppendResp, From: 2, To: 1, Term: 9, Index: 1 << 60, Reject: true, HintIndex: 3, HintTerm: 1},
		{Type: MsgHeartbeatResp, From: 2, To: 1, Term: 9, ReadSeq: 77},
		{Type: MsgSnapshot, From: 1, To: 2, Term: 9, Snapshot: &Snapshot{Index: 5, Term: 4,
			Members: []Member{{1, "x", "y"}}, Data: []byte{0, 1, 2}}},
	}
}

func TestCodecRoundTrip(t *testing.T) {
	for _, m := range sampleMessages() {
		b := AppendMessage(nil, m)
		got, err := DecodeMessage(b)
		if err != nil || !reflect.DeepEqual(got, m) {
			t.Errorf("%v: got %+v, %v", m.Type, got, err)
		}
		for i := range b {
			if _, err := DecodeMessage(b[:i]); err == nil {
				t.Errorf("%v: accepted when cut to %d of %d bytes", m.Type, i, len(b))
			}
		}
	}
}

func FuzzDecodeMessage(f *testing.F) {
	for _, m := range sampleMessages() {
		f.Add(AppendMessage(nil, m))
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		m, err := DecodeMessage(b)
		if err != nil {
			return
		}
		again, err := DecodeMessage(AppendMessage(nil, m))
		if err != nil || !reflect.DeepEqual(m, again) {
			t.Fatalf("not stable: %+v, %+v, %v", m, again, err)
		}
	})
}

func TestNewRejectsGaps(t *testing.T) {
	_, err := New(Config{ID: 1}, HardState{}, Snapshot{}, []Entry{{Index: 2, Term: 1}})
	if err == nil {
		t.Error("accepted a log with a hole")
	}
	if _, err := New(Config{}, HardState{}, Snapshot{}, nil); err == nil {
		t.Error("accepted ID 0")
	}
	if !bytes.Equal(EncodeMembers(SortMembers(members(3, 1, 2))), EncodeMembers(members(1, 2, 3))) {
		t.Error("SortMembers")
	}
}
