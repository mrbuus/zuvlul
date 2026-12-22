// Package sim runs a whole cluster, its network, its disks and its clients
// inside one goroutine under virtual time. Everything random comes from one
// seed, so any failure can be replayed exactly.
//
// The servers are replica.Replica values, the same type the real server uses.
// Only the event loop, the network and the file system are simulated.
package sim

import (
	"container/heap"
	"encoding/binary"
	"fmt"
	"hash"
	"hash/fnv"
	"io"
	"math/rand/v2"
	"runtime/debug"

	"github.com/mrbuus/zuvlul/kv"
	"github.com/mrbuus/zuvlul/linear"
	"github.com/mrbuus/zuvlul/raft"
	"github.com/mrbuus/zuvlul/replica"
)

// Virtual time is in microseconds.
const (
	ms     = int64(1000)
	second = 1000 * ms
)

// Options selects a run. Apart from the deliberate defects, everything not
// listed (loss rate, latency, snapshot frequency, ...) is drawn from the seed.
type Options struct {
	Seed uint64
	// FaultTime is how long, in virtual seconds, faults are injected before
	// the cluster is healed and must recover. Default 10.
	FaultTime int
	Trace     io.Writer // if set, a line per event

	// Defects to plant.
	Raft       raft.Faults
	Replica    replica.Faults
	SkipFsync  bool
	ClientOnly bool // judge only by what clients saw, not by internal state
}

// Stats counts what happened in a run.
type Stats struct {
	Events, Messages, Dropped, Duplicated          int
	Leaders, Crashes, MidWriteCrashes              int
	RecoveryCrashes, TornRecoveries, SnapshotsSent int
	Partitions, Pauses, ConfigChanges              int
	Commits                                        uint64
	OpsDone, OpsUnknown, Retries, Expired          int
}

// Add accumulates.
func (s *Stats) Add(o Stats) {
	s.Events += o.Events
	s.Messages += o.Messages
	s.Dropped += o.Dropped
	s.Duplicated += o.Duplicated
	s.Leaders += o.Leaders
	s.Crashes += o.Crashes
	s.MidWriteCrashes += o.MidWriteCrashes
	s.RecoveryCrashes += o.RecoveryCrashes
	s.TornRecoveries += o.TornRecoveries
	s.SnapshotsSent += o.SnapshotsSent
	s.Partitions += o.Partitions
	s.Pauses += o.Pauses
	s.ConfigChanges += o.ConfigChanges
	s.Commits += o.Commits
	s.OpsDone += o.OpsDone
	s.OpsUnknown += o.OpsUnknown
	s.Retries += o.Retries
	s.Expired += o.Expired
}

// Report is the result of a run.
type Report struct {
	Seed uint64
	// Err describes the first violation, or is nil.
	Err     error
	Verdict linear.Verdict
	Hash    uint64 // digest of the full event sequence
	Stats   Stats
	History []linear.KVOperation
}

type event struct {
	at, seq int64
	run     func()
}

type eventQueue []event

func (q eventQueue) Len() int { return len(q) }
func (q eventQueue) Less(i, j int) bool {
	return q[i].at < q[j].at || (q[i].at == q[j].at && q[i].seq < q[j].seq)
}
func (q eventQueue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *eventQueue) Push(x any)   { *q = append(*q, x.(event)) }
func (q *eventQueue) Pop() any {
	old := *q
	e := old[len(old)-1]
	old[len(old)-1] = event{}
	*q = old[:len(old)-1]
	return e
}

type server struct {
	id          uint64
	disk        *Disk
	rep         *replica.Replica // nil while down
	life        int              // incremented on every crash
	tick        int64            // this machine's idea of a tick
	pausedUntil int64
	midWrite    bool
	seen        view
	callers     map[uint64]func(replica.Reply) // die with the process
}

// params are the seed-dependent conditions of a run.
type params struct {
	loss, dup     float64
	delay, jitter int64
	spike         float64 // chance of a very late message
	pace          int64   // divides the time between faults and their length
	assassin      float64 // chance to kill a leader right when it makes progress
	isolate       bool    // mostly cut off the current leader
	patience      int64   // how long clients wait for one answer, at most
	tries         int     // attempts before a client gives an operation up
	think         int64   // longest pause between a client's operations
	reads         float64 // chance that an operation is a read
	servers       int
	founders      int
	clients, keys int
	config        replica.Config
}

type world struct {
	opt     Options
	p       params
	rng     *rand.Rand
	now     int64
	seq     int64
	queue   eventQueue
	servers []*server
	cut     map[[2]uint64]bool // directed broken links
	inv     *invariants
	clients []*client
	stats   Stats
	err     error
	digest  hash.Hash64
	healed  bool
	nextReq uint64
	clock   int64 // logical time for histories
	history []linear.KVOperation
}

const tick = 10 * ms

// checkSteps bounds the history check per key. The memo table keeps an entry
// per step, so this also bounds memory, to some tens of megabytes.
const checkSteps = 200_000

// Run executes one simulation.
func Run(opt Options) Report {
	if opt.FaultTime == 0 {
		opt.FaultTime = 10
	}
	w := &world{opt: opt, rng: rand.New(rand.NewPCG(opt.Seed, 0x7a75766c756c)),
		cut: map[[2]uint64]bool{}, inv: newInvariants(), digest: fnv.New64a()}
	w.setup()
	w.loop(int64(opt.FaultTime)*second, func() bool { return false })
	if w.err == nil {
		w.heal()
		w.settle()
	}
	for _, c := range w.clients {
		c.abandon()
	}
	r := Report{Seed: opt.Seed, Err: w.err, Hash: w.digest.Sum64(), History: w.history}
	w.stats.Leaders = len(w.inv.leaders)
	w.stats.Commits = w.inv.maxCommit
	r.Stats = w.stats
	if r.Err == nil {
		var part []linear.KVOperation
		r.Verdict, part = linear.CheckKV(w.history, checkSteps)
		if r.Verdict == linear.Violation {
			r.Err = fmt.Errorf("history of key %q is not linearizable (%d operations)",
				part[0].Input.Key, len(part))
		}
	}
	return r
}

func (w *world) chance(p float64) bool { return w.rng.Float64() < p }

// between returns a number in [lo, hi].
func (w *world) between(lo, hi int64) int64 { return lo + w.rng.Int64N(hi-lo+1) }

func (w *world) after(d int64, f func()) {
	w.seq++
	heap.Push(&w.queue, event{w.now + d, w.seq, f})
}

func (w *world) trace(kind byte, a, b uint64, format string, args ...any) {
	var buf [25]byte
	buf[0] = kind
	binary.LittleEndian.PutUint64(buf[1:], uint64(w.now))
	binary.LittleEndian.PutUint64(buf[9:], a)
	binary.LittleEndian.PutUint64(buf[17:], b)
	w.digest.Write(buf[:])
	if w.opt.Trace != nil {
		fmt.Fprintf(w.opt.Trace, "%9.3fms ", float64(w.now)/float64(ms))
		fmt.Fprintf(w.opt.Trace, format+"\n", args...)
	}
}

func (w *world) fail(err error) {
	if w.err == nil && err != nil {
		w.err = err
		w.trace('!', 0, 0, "VIOLATION: %v", err)
	}
}

func (w *world) setup() {
	r := w.rng
	pick := func(vs ...uint64) uint64 { return vs[r.IntN(len(vs))] }
	w.p = params{
		loss: []float64{0, 0.01, 0.05, 0.2}[r.IntN(4)], dup: []float64{0, 0.02, 0.1}[r.IntN(3)],
		delay: w.between(200, 3000), jitter: w.between(100, 8000), spike: []float64{0, 0.01, 0.05}[r.IntN(3)],
		patience: 400 * ms, tries: 12, think: 60 * ms, reads: 0.375,
		pace:    int64(pick(1, 1, 3, 8)),
		servers: 5, founders: []int{3, 3, 5}[r.IntN(3)], clients: 3 + r.IntN(4), keys: 2 + r.IntN(4),
	}
	w.p.config = replica.Config{
		Raft: raft.Config{
			ElectionTicks: 10, HeartbeatTicks: 1 + r.IntN(3), SnapshotTicks: 15,
			MaxBatchBytes: int(pick(1, 200, 1<<20)), MaxInflight: pick(1, 4, 256),
			MaxUncommitted: pick(8, 1024), MaxUncommittedBytes: int(pick(100, 1<<20)), TrailingEntries: pick(1, 5, 50), Faults: w.opt.Raft,
		},
		SnapshotEvery: pick(5, 20, 60, 1000),
		MaxSessions:   int(pick(4, 8, 1000, 1000)),
		Faults:        w.opt.Replica,
	}
	profile := r.IntN(4)
	if profile == 0 {
		// Leader storm: three servers whose leaders keep dying after a few
		// messages, sent one entry at a time. This grows logs that end in
		// different terms, the ground on which Figure 8 of the paper happens.
		w.p.servers, w.p.founders, w.p.assassin, w.p.pace = 3, 3, 0.5, 10
		w.p.loss = 0.2
		w.p.config.Raft.MaxBatchBytes = 1
		w.p.config.SnapshotEvery = 1000
	}
	slow, fast := int64(125), int64(80)
	if profile == 1 {
		// Lonely leader: leaders keep losing their peers but not their clients,
		// which is when a deposed leader could serve stale reads.
		w.p.isolate, w.p.assassin, w.p.loss, w.p.clients, w.p.keys = true, 0, 0, 6, 2
		w.p.patience, w.p.tries, w.p.think, w.p.reads = 100*ms, 60, 40*ms, 0.7
	}
	if profile == 1 || r.IntN(3) == 0 { // badly disagreeing clocks
		slow, fast = 170, 60
		w.p.config.Raft.HeartbeatTicks = 1
	}
	for i := range w.p.founders {
		w.p.config.Bootstrap = append(w.p.config.Bootstrap, raft.Member{ID: uint64(i + 1)})
	}
	for i := range w.p.servers {
		n := &server{id: uint64(i + 1), disk: newDisk(r), tick: tick * w.between(fast, slow) / 100}
		n.disk.lieAboutSync = w.opt.SkipFsync
		n.seen.terms = map[uint64]uint64{}
		w.servers = append(w.servers, n)
		w.start(n)
	}
	for i := range w.p.clients {
		c := &client{w: w, id: i}
		w.clients = append(w.clients, c)
		w.after(w.between(0, 200*ms), c.next)
	}
	w.after(w.between(300*ms, 800*ms), w.nemesis)
}

// loop runs events until the deadline, a violation, or done.
func (w *world) loop(until int64, done func() bool) {
	for w.err == nil && len(w.queue) > 0 && w.queue[0].at <= until && !done() {
		e := heap.Pop(&w.queue).(event)
		w.now = e.at
		w.stats.Events++
		e.run()
	}
	if w.err == nil && !done() {
		w.now = max(w.now, until)
	}
}

// ---- servers ----

func (w *world) start(n *server) {
	if n.rep != nil {
		return // heal already started it
	}
	cfg := w.p.config
	cfg.Raft.ID = n.id
	cfg.Raft.Seed = w.rng.Uint64()
	if int(n.id) > w.p.founders {
		cfg.Bootstrap = nil
	}
	if !w.healed && n.life > 0 && w.chance(0.1) {
		n.disk.budget = w.rng.IntN(6) // the power may fail again during recovery
	}
	rep, err := replica.Open(cfg, n.disk)
	if err != nil && n.disk.crashed {
		w.stats.RecoveryCrashes++
		n.disk.crash()
		w.trace('X', n.id, 0, "node %d crashes while recovering", n.id)
		w.after(w.between(10*ms, second)/w.p.pace, func() { w.start(n) })
		return
	}
	if err != nil {
		w.fail(fmt.Errorf("node %d cannot recover: %w", n.id, err))
		return
	}
	n.rep, n.callers = rep, map[uint64]func(replica.Reply){}
	if rep.TornBytes() > 0 {
		w.stats.TornRecoveries++
	}
	st := rep.Node().Status()
	w.trace('S', n.id, st.Last, "node %d starts: term %d, log to %d, snapshot %d, cut %d torn bytes",
		n.id, st.Term, st.Last, st.Snapshot, rep.TornBytes())
	if n.seen.valid && !w.opt.ClientOnly {
		if err := w.inv.checkRecovery(n, n.midWrite); err != nil {
			w.fail(err)
			return
		}
	}
	n.midWrite = false
	life := n.life
	var beat func()
	beat = func() {
		if n.life == life {
			w.step(n, func() { n.rep.Tick() })
			w.after(n.tick, beat)
		}
	}
	w.after(w.between(0, n.tick), beat)
}

// step lets a node handle one input, then does what it asks for.
func (w *world) step(n *server, input func()) {
	if n.rep == nil {
		return
	}
	if n.pausedUntil > w.now {
		// The process is frozen; the input waits in a socket buffer.
		life := n.life
		w.after(n.pausedUntil-w.now, func() {
			if n.life == life {
				w.step(n, input)
			}
		})
		return
	}
	defer func() {
		if p := recover(); p != nil {
			if w.opt.ClientOnly {
				w.crash(n, false) // from outside, a failed assertion is a crash
				w.after(500*ms, func() { w.start(n) })
				return
			}
			w.fail(fmt.Errorf("node %d panicked: %v\n%s", n.id, p, debug.Stack()))
		}
	}()
	wasLeader := n.rep.Node().Role() == raft.Leader
	input()
	out, err := n.rep.Process()
	if err != nil {
		if !n.disk.crashed {
			w.fail(fmt.Errorf("node %d: %w", n.id, err))
			return
		}
		w.crash(n, true)
		w.after(w.between(10*ms, 2*second)/w.p.pace, func() { w.start(n) })
		return
	}
	if !w.opt.ClientOnly {
		if err := w.inv.check(n, out.Committed); err != nil {
			w.fail(err)
			return
		}
	} else if n.rep.Node().Role() == raft.Leader {
		w.inv.leaders[n.rep.Node().HardState().Term] = n.id
	}
	for _, e := range out.Committed {
		w.trace('C', n.id, e.Index<<20|e.Term, "node %d applies %d (term %d)", n.id, e.Index, e.Term)
	}
	// Losing a leader at the instant it wins or commits is the hardest case for
	// the protocol. The power may go before its messages leave, or after.
	progress := n.rep.Node().Role() == raft.Leader && (!wasLeader || len(out.Committed) > 0)
	kill := progress && !w.healed && w.chance(w.p.assassin)
	if kill {
		defer func() {
			w.crash(n, false)
			w.after(w.between(10*ms, second)/w.p.pace, func() { w.start(n) })
		}()
		if w.chance(0.5) {
			return
		}
	}
	for _, m := range out.Messages {
		if m.Type == raft.MsgSnapshot {
			w.stats.SnapshotsSent++
		}
		w.sendMessage(m)
	}
	for _, r := range out.Replies {
		if f := n.callers[r.ID]; f != nil {
			delete(n.callers, r.ID)
			f(r)
		}
	}
}

func (w *world) crash(n *server, midWrite bool) {
	if n.rep == nil {
		return
	}
	n.rep, n.callers = nil, nil
	n.life++
	n.midWrite = midWrite
	w.stats.Crashes++
	if midWrite {
		w.stats.MidWriteCrashes++
	}
	lost := n.disk.crash()
	w.trace('X', n.id, uint64(n.life), "node %d crashes (mid-write %t, lost unsynced data %t)", n.id, midWrite, lost)
}

// ---- network ----

// transmit delivers f with the current network conditions, zero or more times.
func (w *world) transmit(f func()) {
	w.stats.Messages++
	copies := 1
	if !w.healed {
		if w.chance(w.p.loss) {
			w.stats.Dropped++
			return
		}
		if w.chance(w.p.dup) {
			w.stats.Duplicated++
			copies = 2
		}
	}
	for range copies {
		d := w.p.delay + w.rng.Int64N(w.p.jitter)
		if !w.healed && w.chance(w.p.spike) {
			d += w.rng.Int64N(second)
		}
		w.after(d, f)
	}
}

func (w *world) sendMessage(m raft.Message) {
	link := [2]uint64{m.From, m.To}
	if w.cut[link] {
		w.stats.Dropped++
		return
	}
	// Going through the wire format guarantees that nodes share no memory.
	data := raft.AppendMessage(nil, m)
	w.transmit(func() {
		if w.cut[link] {
			return
		}
		m, err := raft.DecodeMessage(append([]byte(nil), data...))
		if err != nil {
			w.fail(fmt.Errorf("undecodable message: %w", err))
			return
		}
		w.trace('M', m.From<<8|m.To, uint64(m.Type)<<32|m.Term, "%d -> %d %v term %d index %d commit %d entries %d reject %t",
			m.From, m.To, m.Type, m.Term, m.Index, m.Commit, len(m.Entries), m.Reject)
		w.step(w.servers[m.To-1], func() { w.servers[m.To-1].rep.Step(m) })
	})
}

// call sends a client request to a server and routes the answer back.
func (w *world) call(target uint64, submit func(rep *replica.Replica, id uint64), done func(r replica.Reply, leader uint64)) {
	n := w.servers[target-1]
	w.transmit(func() {
		w.step(n, func() {
			w.nextReq++
			id := w.nextReq
			n.callers[id] = func(r replica.Reply) {
				leader := n.rep.Node().Leader()
				w.transmit(func() { done(r, leader) })
			}
			submit(n.rep, id)
		})
	})
}

// ---- faults ----

func (w *world) leader() *server {
	var best *server
	for _, n := range w.servers {
		if n.rep != nil && n.rep.Node().Role() == raft.Leader &&
			(best == nil || n.rep.Node().HardState().Term > best.rep.Node().HardState().Term) {
			best = n
		}
	}
	return best
}

// victim prefers the leader, where faults hurt most.
func (w *world) victim() *server {
	if l := w.leader(); l != nil && w.chance(0.5) {
		return l
	}
	return w.servers[w.rng.IntN(len(w.servers))]
}

// nemesis injects one fault and schedules the next.
func (w *world) nemesis() {
	if w.healed {
		return
	}
	defer w.after(w.between(50*ms, 1200*ms)/w.p.pace, w.nemesis)
	n := w.victim()
	fault := w.rng.IntN(9)
	if l := w.leader(); w.p.isolate && l != nil && w.chance(0.7) {
		n, fault = l, 5
	}
	switch fault {
	case 0, 1: // power cut between two steps
		if n.rep != nil {
			w.crash(n, false)
			w.after(w.between(10*ms, 3*second)/w.p.pace, func() { w.start(n) })
		}
	case 2, 3: // power cut inside one of the next few disk operations
		if n.rep != nil {
			n.disk.budget = w.rng.IntN(8)
		}
	case 4: // split into two sides
		w.stats.Partitions++
		side := map[uint64]bool{}
		for _, s := range w.servers {
			side[s.id] = w.chance(0.5)
		}
		w.partition(func(a, b uint64) bool { return side[a] != side[b] })
	case 5: // isolate one server
		w.stats.Partitions++
		w.partition(func(a, b uint64) bool { return a == n.id || b == n.id })
	case 6: // one-way failures
		w.stats.Partitions++
		w.partition(func(uint64, uint64) bool { return w.chance(0.3) })
	case 7: // the process stops for a while, as in a long GC or VM migration
		w.stats.Pauses++
		n.pausedUntil = w.now + w.between(50*ms, 1500*ms)/w.p.pace
		w.trace('P', n.id, uint64(n.pausedUntil), "node %d pauses until %dms", n.id, n.pausedUntil/ms)
	case 8:
		w.changeMembers()
	}
}

func (w *world) partition(broken func(a, b uint64) bool) {
	clear(w.cut)
	for _, a := range w.servers {
		for _, b := range w.servers {
			if a != b && broken(a.id, b.id) {
				w.cut[[2]uint64{a.id, b.id}] = true
			}
		}
	}
	w.trace('N', uint64(len(w.cut)), 0, "partition: %d links cut", len(w.cut))
	w.after(w.between(100*ms, 3*second)/w.p.pace, func() {
		clear(w.cut)
		w.trace('N', 0, 0, "partition healed")
	})
}

func (w *world) changeMembers() {
	l := w.leader()
	if l == nil {
		return
	}
	ms := l.rep.Node().Members()
	target := uint64(1 + w.rng.IntN(len(w.servers)))
	in := false
	for _, m := range ms {
		in = in || m.ID == target
	}
	if in && len(ms) <= 2 {
		return
	}
	w.trace('G', target, l.id, "ask node %d to change membership of %d (member: %t)", l.id, target, in)
	w.step(l, func() {
		w.nextReq++
		l.callers[w.nextReq] = func(r replica.Reply) {
			if r.Err == nil {
				w.stats.ConfigChanges++
			}
		}
		if in {
			l.rep.RemoveMember(w.nextReq, target)
		} else {
			l.rep.AddMember(w.nextReq, raft.Member{ID: target})
		}
	})
}

// ---- recovery ----

func (w *world) heal() {
	w.healed = true
	clear(w.cut)
	for _, n := range w.servers {
		n.disk.budget = -1
		n.pausedUntil = 0
		if n.rep == nil {
			w.start(n)
		}
	}
	w.trace('H', 0, 0, "all faults healed")
}

// settle checks liveness: with a working network every client makes progress
// and all members converge.
func (w *world) settle() {
	const extraOps, limit = 5, 60 * second
	deadline := w.now + limit
	goal := map[*client]int{}
	for _, c := range w.clients {
		goal[c] = c.done + extraOps
	}
	w.loop(deadline, func() bool {
		for _, c := range w.clients {
			if c.done < goal[c] {
				return false
			}
		}
		return true
	})
	for _, c := range w.clients {
		if w.err == nil && c.done < goal[c] {
			w.fail(fmt.Errorf("liveness: client %d is stuck %d virtual seconds after all faults ended", c.id, limit/second))
			return
		}
		c.stop = true
	}
	w.loop(deadline+limit, w.converged)
	if w.err == nil && !w.converged() {
		w.fail(fmt.Errorf("liveness: replicas did not converge"))
	}
}

func (w *world) converged() bool {
	l := w.leader()
	if l == nil {
		return false
	}
	for _, m := range l.rep.Node().Members() {
		n := w.servers[m.ID-1]
		if n.rep == nil || n.rep.Applied() != l.rep.Node().Status().Last ||
			n.rep.State().Digest() != l.rep.State().Digest() {
			return false
		}
	}
	return true
}

// ---- clients ----

// client issues one operation at a time and retries it until it learns the
// outcome or gives up.
type client struct {
	w       *world
	id      int
	session uint64
	seq     uint64
	lastSaw [8]string
	done    int
	stop    bool

	opNo    int // distinguishes answers to this operation from older ones
	try     int
	busy    bool
	in      linear.KVInput
	started int64
	hint    uint64
}

func (c *client) next() {
	if c.stop {
		return
	}
	w := c.w
	c.opNo++
	c.try = 0
	if c.session == 0 {
		c.attempt()
		return
	}
	k := w.rng.IntN(w.p.keys)
	c.in = linear.KVInput{Kind: []linear.Kind{linear.Put, linear.Put, linear.Delete, linear.CAS, linear.CAS}[w.rng.IntN(5)],
		Key: fmt.Sprintf("k%d", k)}
	if w.chance(w.p.reads) {
		c.in.Kind = linear.Get
	}
	if c.in.Kind == linear.Put || c.in.Kind == linear.CAS {
		c.in.Value = fmt.Sprintf("c%d.%d", c.id, c.opNo)
	}
	if c.in.Kind == linear.CAS {
		c.in.Expect = c.lastSaw[k]
		c.in.ExpectAbsent = c.in.Expect == ""
	}
	if c.in.Kind != linear.Get {
		c.seq++
	}
	c.busy = true
	w.clock++
	c.started = w.clock
	c.attempt()
}

func (c *client) attempt() {
	w, op := c.w, c.opNo
	c.try++
	if c.try > 1 {
		w.stats.Retries++
	}
	if c.try > w.p.tries && !w.healed {
		c.abandon()
		c.next()
		return
	}
	target := c.hint
	if target == 0 || w.chance(0.2) {
		target = uint64(1 + w.rng.IntN(len(w.servers)))
	}
	try := c.try
	w.call(target, c.request(), func(r replica.Reply, leader uint64) {
		if c.opNo != op {
			return
		}
		if r.Err == nil {
			c.finish(r.Result)
			return
		}
		// Every error reply is retried with the same sequence number: the
		// command either did not happen or is recognised as a duplicate.
		if c.try == try {
			c.hint = leader
			w.after(w.between(ms, 30*ms), func() {
				if c.opNo == op && c.try == try {
					c.attempt()
				}
			})
		}
	})
	w.after(w.between(w.p.patience*3/8, w.p.patience), func() {
		if c.opNo == op && c.try == try {
			c.hint = 0
			c.attempt()
		}
	})
}

func (c *client) request() func(*replica.Replica, uint64) {
	if c.session == 0 {
		return func(r *replica.Replica, id uint64) { r.Submit(id, kv.Command{Op: kv.OpRegister}) }
	}
	in := c.in
	if in.Kind == linear.Get {
		return func(r *replica.Replica, id uint64) { r.Read(id, in.Key) }
	}
	cmd := kv.Command{Op: map[linear.Kind]kv.Op{linear.Put: kv.OpPut, linear.Delete: kv.OpDelete, linear.CAS: kv.OpCAS}[in.Kind],
		Session: c.session, Seq: c.seq, Key: in.Key, Value: []byte(in.Value),
		Expect: []byte(in.Expect), ExpectAbsent: in.ExpectAbsent}
	return func(r *replica.Replica, id uint64) { r.Submit(id, cmd) }
}

func (c *client) finish(res kv.Result) {
	w := c.w
	defer w.after(w.between(ms, w.p.think), c.next)
	if c.session == 0 {
		c.session, c.seq = res.Session, 0
		c.opNo++ // ignore answers to duplicate registrations
		return
	}
	switch res.Err {
	case kv.ErrSessionExpired:
		// An earlier copy may have been applied before the session went away.
		w.stats.Expired++
		c.abandon()
		c.session = 0
		return
	case kv.ErrStaleSeq:
		w.fail(fmt.Errorf("client %d: newest command %d refused as stale", c.id, c.seq))
		return
	}
	c.lastSaw[c.in.Key[1]-'0'] = map[bool]string{true: c.in.Value, false: string(res.Value)}[c.in.Kind == linear.Put || c.in.Kind == linear.CAS && res.OK]
	c.record(linear.KVOutput{OK: res.OK, Found: res.Found, Value: string(res.Value)}, false)
	w.stats.OpsDone++
	c.done++
	w.trace('O', uint64(c.id), uint64(c.opNo), "%s", linear.FormatKV(w.history[len(w.history)-1]))
}

// abandon records the current operation as "outcome unknown".
func (c *client) abandon() {
	if c.busy {
		c.record(linear.KVOutput{}, true)
		c.w.stats.OpsUnknown++
	}
}

func (c *client) record(out linear.KVOutput, pending bool) {
	c.busy = false
	c.opNo++
	c.w.clock++
	c.w.history = append(c.w.history, linear.KVOperation{Client: c.id, Input: c.in, Output: out,
		Call: c.started, Return: c.w.clock, Pending: pending})
}
