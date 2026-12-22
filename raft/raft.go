package raft

import (
	"fmt"
	"slices"
)

type progressState uint8

const (
	// probing: we do not know where the logs meet; one Append at a time.
	probing progressState = iota
	// replicating: logs agree, stream entries without waiting.
	replicating
	// snapshotting: a snapshot is on its way, send nothing else.
	snapshotting
)

// progress is what a leader knows about one follower.
type progress struct {
	match, next uint64
	state       progressState
	paused      bool // probing: an Append is outstanding
	poke        bool // send an Append even if there is nothing new
	sentCommit  uint64
	snapTicks   int
	active      bool // heard from since the last quorum check
	readAck     uint64
}

// memberSet is a configuration and the log index that introduced it.
type memberSet struct {
	index   uint64
	members []Member
}

type pendingRead struct {
	id, index, seq uint64
}

// Node is one Raft participant. It is not safe for concurrent use.
type Node struct {
	cfg Config
	id  uint64
	rng uint64

	term   uint64
	vote   uint64
	role   Role
	leader uint64
	log    raftLog
	snap   Snapshot
	// configs always has at least one element; the last one is in force. A
	// server uses the newest configuration in its log, committed or not.
	configs []memberSet

	elapsed int // ticks since the last sign of a leader, or since campaigning
	timeout int
	votes   map[uint64]bool

	peers         map[uint64]*progress
	heartbeatTick int
	quorumTick    int
	readSeq       uint64
	reads         []pendingRead
	heartbeatDue  bool
	uncommitted   int // bytes appended by this leader and not yet committed

	hardDirty   bool
	installSnap bool
	msgs        []Message
	readStates  []ReadState
}

// New builds a node from what was found on disk. For a brand new cluster every
// founding server passes the same snapshot at index 0 with the member list; a
// server that will be added later passes an empty list and waits.
func New(cfg Config, hs HardState, snap Snapshot, entries []Entry) (*Node, error) {
	cfg.setDefaults()
	if cfg.ID == None {
		return nil, fmt.Errorf("raft: node ID must not be zero")
	}
	n := &Node{cfg: cfg, id: cfg.ID, rng: cfg.Seed ^ cfg.ID*0x9E3779B97F4A7C15,
		term: hs.Term, vote: hs.Vote, snap: snap}
	n.log.reset(snap.Index, snap.Term)
	n.configs = []memberSet{{snap.Index, SortMembers(snap.Members)}}
	for _, e := range entries {
		if e.Index != n.log.last()+1 {
			return nil, fmt.Errorf("raft: gap in stored log: have %d, next is %d", n.log.last(), e.Index)
		}
		n.log.append(e)
		if err := n.noteConfig(e); err != nil {
			return nil, err
		}
	}
	n.log.stable = n.log.last()
	n.resetTimeout()
	return n, nil
}

func (n *Node) rand() uint64 { // splitmix64
	n.rng += 0x9E3779B97F4A7C15
	z := n.rng
	z = (z ^ z>>30) * 0xBF58476D1CE4E5B9
	z = (z ^ z>>27) * 0x94D049BB133111EB
	return z ^ z>>31
}

func (n *Node) resetTimeout() {
	n.elapsed = 0
	n.timeout = n.cfg.ElectionTicks + int(n.rand()%uint64(n.cfg.ElectionTicks))
}

func (n *Node) members() []Member { return n.configs[len(n.configs)-1].members }
func (n *Node) isMember() bool    { return hasMember(n.members(), n.id) }
func (n *Node) quorum() int       { return len(n.members())/2 + 1 }

func (n *Node) send(m Message) {
	m.From = n.id
	if m.Term == 0 {
		m.Term = n.term
	}
	n.msgs = append(n.msgs, m)
}

// ---- time ----

// Tick advances the logical clock by one unit.
func (n *Node) Tick() {
	if n.role != Leader {
		n.elapsed++
		if n.elapsed >= n.timeout && n.isMember() {
			n.preCampaign()
		}
		return
	}
	for _, p := range n.peers {
		if p.state == snapshotting {
			if p.snapTicks++; p.snapTicks >= n.cfg.SnapshotTicks {
				p.state, p.next, p.paused = probing, p.match+1, false
			}
		}
	}
	n.quorumTick++
	if n.quorumTick >= n.cfg.ElectionTicks {
		n.quorumTick = 0
		if !n.quorumActive() {
			// A leader that cannot reach a majority steps down, so clients
			// stop waiting on it and it stops refusing pre-votes.
			n.becomeFollower(n.term, None)
			return
		}
	}
	n.heartbeatTick++
	if n.heartbeatTick >= n.cfg.HeartbeatTicks {
		n.heartbeatDue = true
	}
}

func (n *Node) quorumActive() bool {
	count := 0
	for _, m := range n.members() {
		if m.ID == n.id {
			count++
		} else if p := n.peers[m.ID]; p.active {
			count++
			p.active = false
		}
	}
	return count >= n.quorum()
}

// ---- role changes ----

func (n *Node) becomeFollower(term, leader uint64) {
	if term > n.term {
		n.term, n.vote = term, None
		n.hardDirty = true
	}
	if n.role != Follower {
		n.resetTimeout()
	}
	n.role, n.leader = Follower, leader
	n.peers, n.reads, n.votes, n.heartbeatDue = nil, nil, nil, false
}

// preCampaign asks whether an election could succeed before disturbing anyone
// with a higher term.
func (n *Node) preCampaign() {
	n.role, n.leader = PreCandidate, None
	n.resetTimeout()
	n.votes = map[uint64]bool{n.id: true}
	if n.countVotes() {
		n.campaign()
		return
	}
	n.requestVotes(MsgPreVote, n.term+1)
}

func (n *Node) campaign() {
	n.role, n.leader = Candidate, None
	n.term++
	n.vote = n.id
	n.hardDirty = true
	n.resetTimeout()
	n.votes = map[uint64]bool{n.id: true}
	if n.countVotes() {
		n.becomeLeader()
		return
	}
	n.requestVotes(MsgVote, n.term)
}

func (n *Node) requestVotes(t MessageType, term uint64) {
	for _, m := range n.members() {
		if m.ID != n.id {
			n.send(Message{Type: t, To: m.ID, Term: term, Index: n.log.last(), LogTerm: n.log.lastTerm()})
		}
	}
}

func (n *Node) countVotes() bool {
	count := 0
	for _, m := range n.members() {
		if n.votes[m.ID] {
			count++
		}
	}
	return count >= n.quorum()
}

func (n *Node) becomeLeader() {
	n.role, n.leader, n.votes = Leader, n.id, nil
	n.heartbeatTick, n.quorumTick, n.readSeq, n.reads = 0, 0, 0, nil
	n.uncommitted = 0
	n.peers = map[uint64]*progress{}
	n.syncPeers()
	n.appendLocal(EntryNoop, nil)
}

// syncPeers makes the progress table match the configuration in force.
func (n *Node) syncPeers() {
	if n.role != Leader {
		return
	}
	for _, m := range n.members() {
		if m.ID != n.id && n.peers[m.ID] == nil {
			n.peers[m.ID] = &progress{next: n.log.last() + 1, active: true}
		}
	}
	for id := range n.peers {
		if !hasMember(n.members(), id) {
			delete(n.peers, id)
		}
	}
}

// ---- local requests ----

// Propose appends a command to the leader's log and returns its position. The
// command is committed only if that index is later applied with that term.
func (n *Node) Propose(data []byte) (index, term uint64, err error) {
	if n.role != Leader {
		return 0, 0, ErrNotLeader
	}
	if n.log.last()-n.log.committed >= n.cfg.MaxUncommitted ||
		(n.uncommitted > 0 && n.uncommitted+len(data) > n.cfg.MaxUncommittedBytes) {
		return 0, 0, ErrBusy
	}
	return n.appendLocal(EntryNormal, data), n.term, nil
}

// AddMember proposes a configuration with one more server.
func (n *Node) AddMember(m Member) (index, term uint64, err error) {
	if m.ID == None || hasMember(n.members(), m.ID) {
		return 0, 0, ErrBadConfig
	}
	return n.proposeConfig(SortMembers(append(slices.Clone(n.members()), m)))
}

// RemoveMember proposes a configuration with one server fewer. A leader that
// removes itself keeps leading until the change commits, then steps down.
func (n *Node) RemoveMember(id uint64) (index, term uint64, err error) {
	if !hasMember(n.members(), id) || len(n.members()) == 1 {
		return 0, 0, ErrBadConfig
	}
	ms := slices.DeleteFunc(slices.Clone(n.members()), func(m Member) bool { return m.ID == id })
	return n.proposeConfig(ms)
}

func (n *Node) proposeConfig(ms []Member) (uint64, uint64, error) {
	if n.role != Leader {
		return 0, 0, ErrNotLeader
	}
	// Changing one server at a time is safe because neighbouring majorities
	// overlap, but only if changes are serialised, and only once this leader
	// has committed in its own term (the 2015 correction to the thesis).
	if n.configs[len(n.configs)-1].index > n.log.committed {
		return 0, 0, ErrConfigInFlight
	}
	if !n.committedInTerm() {
		return 0, 0, ErrNotReady
	}
	return n.appendLocal(EntryConfig, EncodeMembers(ms)), n.term, nil
}

func (n *Node) committedInTerm() bool { return n.log.matches(n.log.committed, n.term) }

func (n *Node) appendLocal(t EntryType, data []byte) uint64 {
	e := Entry{Index: n.log.last() + 1, Term: n.term, Type: t, Data: data}
	n.log.append(e)
	n.uncommitted += len(data)
	if err := n.noteConfig(e); err != nil {
		panic(err) // we encoded it ourselves
	}
	n.maybeCommit() // a single-server cluster commits at once
	return e.Index
}

func (n *Node) noteConfig(e Entry) error {
	if e.Type != EntryConfig {
		return nil
	}
	ms, err := DecodeMembers(e.Data)
	if err != nil {
		return fmt.Errorf("raft: config entry %d: %w", e.Index, err)
	}
	n.configs = append(n.configs, memberSet{e.Index, ms})
	n.syncPeers()
	return nil
}

// ReadIndex registers a linearizable read (thesis 6.4). The matching ReadState
// appears after a majority confirms, in a heartbeat round started from now on,
// that this node is still leader. Pending reads vanish if it steps down.
func (n *Node) ReadIndex(id uint64) error {
	if n.role != Leader {
		return ErrNotLeader
	}
	// Until something from this term commits, our commit index may lag behind
	// what an earlier leader already acknowledged.
	if !n.committedInTerm() {
		return ErrNotReady
	}
	if n.cfg.Faults.ReadWithoutQuorum {
		n.readStates = append(n.readStates, ReadState{id, n.log.committed})
		return nil
	}
	n.readSeq++
	n.reads = append(n.reads, pendingRead{id, n.log.committed, n.readSeq})
	n.heartbeatDue = true
	n.releaseReads()
	return nil
}

func (n *Node) releaseReads() {
	if len(n.reads) == 0 {
		return
	}
	acked := n.quorumValue(n.readSeq, func(p *progress) uint64 { return p.readAck })
	for len(n.reads) > 0 && n.reads[0].seq <= acked {
		n.readStates = append(n.readStates, ReadState{n.reads[0].id, n.reads[0].index})
		n.reads = n.reads[1:]
	}
}

// quorumValue returns the largest value reached by a majority of members.
func (n *Node) quorumValue(self uint64, get func(*progress) uint64) uint64 {
	vals := make([]uint64, 0, len(n.members()))
	for _, m := range n.members() {
		if m.ID == n.id {
			vals = append(vals, self)
		} else {
			vals = append(vals, get(n.peers[m.ID]))
		}
	}
	slices.Sort(vals)
	return vals[len(vals)-n.quorum()]
}

func (n *Node) maybeCommit() {
	i := n.quorumValue(n.log.last(), func(p *progress) uint64 { return p.match })
	// Only entries of the current term commit by counting replicas; older
	// ones commit indirectly through them (paper 5.4.2).
	if i <= n.log.committed || (!n.log.matches(i, n.term) && !n.cfg.Faults.CommitAnyTerm) {
		return
	}
	for _, e := range n.log.slice(n.log.committed+1, i) {
		if e.Term == n.term {
			n.uncommitted -= len(e.Data)
		}
	}
	n.log.commitTo(i)
	if !n.isMember() && n.configs[len(n.configs)-1].index <= n.log.committed {
		n.replicateAll() // let the others learn the commit before we go
		n.becomeFollower(n.term, None)
	}
}

// ---- messages ----

// Step handles one message from another node.
func (n *Node) Step(m Message) {
	if m.To != n.id || m.From == n.id || m.From == None {
		return
	}
	fromLeader := m.Type == MsgAppend || m.Type == MsgHeartbeat || m.Type == MsgSnapshot
	switch {
	case m.Term > n.term:
		// Pre-vote traffic talks about a term nobody has entered yet.
		if m.Type == MsgPreVote || (m.Type == MsgPreVoteResp && !m.Reject) {
			break
		}
		n.becomeFollower(m.Term, None)
	case m.Term < n.term:
		// Tell the sender about our term, so that a stale leader steps down.
		switch {
		case fromLeader:
			n.send(Message{Type: MsgAppendResp, To: m.From, Reject: true})
		case m.Type == MsgPreVote:
			n.send(Message{Type: MsgPreVoteResp, To: m.From, Reject: true})
		case m.Type == MsgVote:
			n.send(Message{Type: MsgVoteResp, To: m.From, Reject: true})
		}
		return
	}
	if fromLeader {
		if n.role == Leader {
			panic(fmt.Sprintf("raft: two leaders in term %d: %d and %d", n.term, n.id, m.From))
		}
		n.becomeFollower(m.Term, m.From)
		n.elapsed = 0
	}

	switch m.Type {
	case MsgPreVote:
		n.handlePreVote(m)
	case MsgVote:
		n.handleVote(m)
	case MsgPreVoteResp:
		if n.role == PreCandidate && !m.Reject && m.Term == n.term+1 {
			n.votes[m.From] = true
			if n.countVotes() {
				n.campaign()
			}
		}
	case MsgVoteResp:
		if n.role == Candidate && !m.Reject {
			n.votes[m.From] = true
			if n.countVotes() {
				n.becomeLeader()
			}
		}
	case MsgAppend:
		n.handleAppend(m)
	case MsgHeartbeat:
		n.log.commitTo(m.Commit)
		n.send(Message{Type: MsgHeartbeatResp, To: m.From, ReadSeq: m.ReadSeq})
	case MsgSnapshot:
		n.handleSnapshot(m)
	case MsgAppendResp:
		if p := n.peers[m.From]; p != nil {
			n.handleAppendResp(p, m)
		}
	case MsgHeartbeatResp:
		if p := n.peers[m.From]; p != nil {
			p.active, p.paused = true, false
			if p.match < n.log.last() {
				p.poke = true // an Append may have been lost
			}
			p.readAck = max(p.readAck, m.ReadSeq)
			n.releaseReads()
		}
	}
}

// upToDate is the election restriction (paper 5.4.1).
func (n *Node) upToDate(m Message) bool {
	if n.cfg.Faults.VoteForStaleLog {
		return true
	}
	lt := n.log.lastTerm()
	return m.LogTerm > lt || (m.LogTerm == lt && m.Index >= n.log.last())
}

func (n *Node) handlePreVote(m Message) {
	// Someone who still hears a leader refuses, so a node returning from a
	// partition, or one removed from the cluster, cannot force an election.
	hasLeader := n.role == Leader || (n.leader != None && n.elapsed < n.cfg.ElectionTicks)
	if m.Term > n.term && !hasLeader && n.upToDate(m) {
		n.send(Message{Type: MsgPreVoteResp, To: m.From, Term: m.Term})
		return
	}
	n.send(Message{Type: MsgPreVoteResp, To: m.From, Reject: true})
}

func (n *Node) handleVote(m Message) {
	free := n.vote == m.From || (n.vote == None && n.leader == None)
	if n.cfg.Faults.VoteTwice {
		free = n.role == Follower
	}
	if !free || !n.upToDate(m) {
		n.send(Message{Type: MsgVoteResp, To: m.From, Reject: true})
		return
	}
	n.vote = m.From
	n.hardDirty = true
	n.elapsed = 0
	n.send(Message{Type: MsgVoteResp, To: m.From})
}

func (n *Node) handleAppend(m Message) {
	prev, prevTerm, es := m.Index, m.LogTerm, m.Entries
	if prev < n.log.committed {
		// The part up to our commit index is known to agree; skip it.
		skip := n.log.committed - prev
		if uint64(len(es)) <= skip {
			n.send(Message{Type: MsgAppendResp, To: m.From, Index: n.log.committed})
			return
		}
		prev, es = n.log.committed, es[skip:]
		prevTerm, _ = n.log.term(prev)
	}
	if !n.log.matches(prev, prevTerm) {
		hint := n.log.lastNotAfterTerm(prev, prevTerm)
		ht, _ := n.log.term(hint)
		n.send(Message{Type: MsgAppendResp, To: m.From, Reject: true, Index: m.Index,
			HintIndex: hint, HintTerm: ht})
		return
	}
	for i, e := range es {
		if n.log.matches(e.Index, e.Term) {
			continue // already have it; a delayed Append must not shorten the log
		}
		if e.Index <= n.log.last() {
			n.log.truncateAfter(e.Index - 1)
			for n.configs[len(n.configs)-1].index >= e.Index {
				n.configs = n.configs[:len(n.configs)-1]
			}
		}
		n.log.append(es[i:]...)
		for _, e := range es[i:] {
			if err := n.noteConfig(e); err != nil {
				panic(err)
			}
		}
		break
	}
	lastNew := prev + uint64(len(es))
	n.log.commitTo(min(m.Commit, lastNew))
	n.send(Message{Type: MsgAppendResp, To: m.From, Index: lastNew})
}

func (n *Node) handleSnapshot(m Message) {
	s := m.Snapshot
	if s == nil {
		return
	}
	if s.Index > n.log.committed {
		if n.log.matches(s.Index, s.Term) {
			n.log.commitTo(s.Index) // we have the entries, no need to install
		} else {
			n.log.reset(s.Index, s.Term)
			n.snap = *s
			n.configs = []memberSet{{s.Index, SortMembers(s.Members)}}
			n.installSnap = true
		}
	}
	n.send(Message{Type: MsgAppendResp, To: m.From, Index: n.log.committed})
}

func (n *Node) handleAppendResp(p *progress, m Message) {
	p.active = true
	if m.Reject {
		stale := m.Index <= p.match || p.state == snapshotting ||
			(p.state == probing && m.Index != p.next-1)
		if stale {
			return
		}
		meet := n.log.lastNotAfterTerm(m.HintIndex, m.HintTerm)
		p.state, p.paused = probing, false
		p.next = max(p.match+1, min(m.Index, meet+1))
		return
	}
	if m.Index < p.match || m.Index > n.log.last() {
		return
	}
	p.match = m.Index
	p.next = max(p.next, p.match+1)
	// A late acknowledgement of an older Append does not end a snapshot.
	if p.state == probing || (p.state == snapshotting && p.match >= n.log.offset) {
		p.state, p.paused, p.next = replicating, false, p.match+1
	}
	n.maybeCommit()
}

// ---- output ----

func (n *Node) replicateAll() {
	for _, m := range n.members() {
		if m.ID != n.id {
			n.replicate(m.ID, n.peers[m.ID])
		}
	}
}

// replicate sends whatever one follower can take now.
func (n *Node) replicate(id uint64, p *progress) {
	for {
		if p.state == snapshotting || (p.state == probing && p.paused) {
			return
		}
		full := p.state == replicating && p.next-p.match > n.cfg.MaxInflight
		news := p.next <= n.log.last() && !full
		if !news && !p.poke && p.sentCommit >= n.log.committed {
			return
		}
		prevTerm, ok := n.log.term(p.next - 1)
		if !ok {
			s := n.snap
			n.send(Message{Type: MsgSnapshot, To: id, Snapshot: &s})
			p.state, p.snapTicks, p.poke = snapshotting, 0, false
			return
		}
		var es []Entry
		if news {
			es = n.log.batch(p.next, n.cfg.MaxBatchBytes)
		}
		n.send(Message{Type: MsgAppend, To: id, Index: p.next - 1, LogTerm: prevTerm,
			Commit: n.log.committed, Entries: es})
		p.sentCommit, p.poke = n.log.committed, false
		if p.state == probing {
			p.paused = true
			return
		}
		p.next += uint64(len(es))
	}
}

// Ready collects all pending work; see the Ready type for the contract.
// Appends are built here rather than in Propose, so that proposals made
// between two calls share one message and one fsync.
func (n *Node) Ready() Ready {
	if n.role == Leader {
		if n.heartbeatDue {
			n.heartbeatDue, n.heartbeatTick = false, 0
			for _, m := range n.members() {
				if p := n.peers[m.ID]; p != nil {
					n.send(Message{Type: MsgHeartbeat, To: m.ID,
						Commit: min(p.match, n.log.committed), ReadSeq: n.readSeq})
				}
			}
		}
		n.replicateAll()
	}
	rd := Ready{Messages: n.msgs, Reads: n.readStates}
	n.msgs, n.readStates = nil, nil
	if n.hardDirty {
		n.hardDirty = false
		rd.HardState = &HardState{n.term, n.vote}
	}
	if n.installSnap {
		n.installSnap = false
		s := n.snap
		rd.Snapshot = &s
	}
	rd.Entries = n.log.slice(n.log.stable+1, n.log.last())
	n.log.stable = n.log.last()
	rd.Committed = n.log.slice(n.log.applied+1, n.log.committed)
	n.log.applied = n.log.committed
	return rd
}

// Compact records a state machine snapshot taken at index, which must already
// be applied, and drops old entries from memory. The returned snapshot and
// EntriesAfter(index) are what has to be stored.
func (n *Node) Compact(index uint64, data []byte) (Snapshot, error) {
	if index <= n.snap.Index || index > n.log.applied {
		return Snapshot{}, fmt.Errorf("raft: cannot compact at %d (snapshot %d, applied %d)",
			index, n.snap.Index, n.log.applied)
	}
	term, _ := n.log.term(index)
	at := 0
	for i, c := range n.configs {
		if c.index <= index {
			at = i
		}
	}
	n.configs = slices.Clone(n.configs[at:])
	n.snap = Snapshot{Index: index, Term: term, Members: n.configs[0].members, Data: data}
	if index > n.cfg.TrailingEntries {
		n.log.compact(index - n.cfg.TrailingEntries)
	}
	return n.snap, nil
}

// EntriesAfter returns the log entries following index.
func (n *Node) EntriesAfter(index uint64) []Entry { return n.log.slice(index+1, n.log.last()) }

// HardState returns the current term and vote.
func (n *Node) HardState() HardState { return HardState{n.term, n.vote} }

// Term returns the term of the entry at index, if it is still in memory.
func (n *Node) Term(index uint64) (uint64, bool) { return n.log.term(index) }

// PeerStatus is the leader's view of one follower.
type PeerStatus struct {
	ID    uint64 `json:"id"`
	Match uint64 `json:"match"`
	Next  uint64 `json:"next"`
}

// Status is a copy of the node's externally interesting state.
type Status struct {
	ID       uint64
	Role     Role
	Term     uint64
	Vote     uint64
	Leader   uint64
	First    uint64 // first index still in memory
	Last     uint64
	Commit   uint64
	Applied  uint64
	Snapshot uint64
	Elapsed  int
	Timeout  int
	Members  []Member
	Peers    []PeerStatus
}

// Status reports the current state.
func (n *Node) Status() Status {
	s := Status{ID: n.id, Role: n.role, Term: n.term, Vote: n.vote, Leader: n.leader,
		First: n.log.offset + 1, Last: n.log.last(), Commit: n.log.committed, Applied: n.log.applied,
		Snapshot: n.snap.Index, Elapsed: n.elapsed, Timeout: n.timeout, Members: slices.Clone(n.members())}
	for _, m := range n.members() {
		if p := n.peers[m.ID]; p != nil {
			s.Peers = append(s.Peers, PeerStatus{m.ID, p.match, p.next})
		}
	}
	return s
}

// Role, Leader and Members are cheap accessors for hot paths.
func (n *Node) Role() Role { return n.role }

// Leader returns the known leader or None.
func (n *Node) Leader() uint64 { return n.leader }

// Members returns the configuration in force. Do not modify it.
func (n *Node) Members() []Member { return n.members() }
