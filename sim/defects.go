package sim

import (
	"runtime"
	"sync"

	"github.com/mrbuus/zuvlul/raft"
	"github.com/mrbuus/zuvlul/replica"
)

// Defect is a rule removed on purpose. Finding all of them is the evidence
// that a clean run means something.
type Defect struct {
	Name    string
	Removed string
	Apply   func(*Options)
	// Seed is where a search finds it quickly today. It is only a hint.
	Seed uint64
	// Invisible: clients alone rarely or never notice, only the invariants do.
	Invisible bool
}

// Defects lists every planted bug.
var Defects = []Defect{
	{"commit-any-term", "commit only entries of the current term by counting (Figure 8)",
		func(o *Options) { o.Raft = raft.Faults{CommitAnyTerm: true} }, 100, true},
	{"vote-twice", "one vote per term",
		func(o *Options) { o.Raft = raft.Faults{VoteTwice: true} }, 0, true},
	{"vote-stale-log", "vote only for candidates with an up-to-date log",
		func(o *Options) { o.Raft = raft.Faults{VoteForStaleLog: true} }, 0, false},
	{"read-no-quorum", "confirm leadership before answering a read",
		func(o *Options) { o.Raft = raft.Faults{ReadWithoutQuorum: true} }, 340, false},
	{"local-reads", "read only through the leader",
		func(o *Options) { o.Replica = replica.Faults{StaleReads: true} }, 0, false},
	{"no-dedup", "apply each client command once",
		func(o *Options) { o.Replica = replica.Faults{NoDedup: true} }, 0, false},
	{"no-fsync", "fsync the log before answering",
		func(o *Options) { o.SkipFsync = true }, 0, false},
}

// RunMany runs n consecutive seeds on several goroutines and hands the reports
// to each one at a time, in no particular order. If each returns false no
// further seeds are started.
func RunMany(opt Options, n uint64, workers int, each func(Report) bool) {
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	var mu sync.Mutex
	var wg sync.WaitGroup
	next, end := opt.Seed, opt.Seed+n
	for range workers {
		wg.Go(func() {
			for {
				mu.Lock()
				o := opt
				o.Seed = next
				if next >= end {
					mu.Unlock()
					return
				}
				next++
				mu.Unlock()
				r := Run(o)
				mu.Lock()
				if !each(r) {
					next = end
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()
}
