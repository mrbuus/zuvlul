package sim

import (
	"bytes"
	"flag"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/mrbuus/zuvlul/linear"
)

var (
	seeds = flag.Uint64("seeds", 200, "number of seeds to simulate")
	start = flag.Uint64("start", 0, "first seed")
)

// TestSafetyAndLiveness is the main test of the project.
func TestSafetyAndLiveness(t *testing.T) {
	var sum Stats
	gaveUp := 0
	RunMany(Options{Seed: *start}, *seeds, 0, func(r Report) bool {
		sum.Add(r.Stats)
		if r.Err != nil {
			t.Errorf("seed %d: %v\nreplay with: go run ./cmd/zuvlul sim -start %d -seeds 1 -trace", r.Seed, r.Err, r.Seed)
		}
		if r.Verdict == linear.GaveUp {
			gaveUp++
		}
		return true
	})
	t.Logf("%d seeds, %d inconclusive histories: %+v", *seeds, gaveUp, sum)
	if gaveUp > int(*seeds)/50 {
		t.Errorf("%d histories were too hard to check", gaveUp)
	}
	// A test that injects nothing proves nothing.
	if *seeds >= 100 {
		for name, n := range map[string]int{"dropped messages": sum.Dropped, "duplicates": sum.Duplicated,
			"mid-write crashes": sum.MidWriteCrashes, "crashes in recovery": sum.RecoveryCrashes,
			"torn logs": sum.TornRecoveries, "snapshots": sum.SnapshotsSent, "partitions": sum.Partitions,
			"membership changes": sum.ConfigChanges, "expired sessions": sum.Expired, "retries": sum.Retries} {
			if n < 20 {
				t.Errorf("only %d %s in %d seeds", n, name, *seeds)
			}
		}
	}
}

func TestReplayIsExact(t *testing.T) {
	for seed := range uint64(10) {
		var a, b bytes.Buffer
		r1 := Run(Options{Seed: seed, Trace: &a})
		r2 := Run(Options{Seed: seed, Trace: &b})
		if r1.Hash != r2.Hash || !bytes.Equal(a.Bytes(), b.Bytes()) {
			t.Fatalf("seed %d gave two different runs", seed)
		}
		if r3 := Run(Options{Seed: seed + 1000}); r3.Hash == r1.Hash {
			t.Errorf("seeds %d and %d gave the same run", seed, seed+1000)
		}
	}
}

// TestDefectsAreCaught removes one rule at a time and demands a failure. With
// judge "clients" the simulator may use only the operations clients saw.
func TestDefectsAreCaught(t *testing.T) {
	const limit = 600
	for _, d := range Defects {
		for _, clientOnly := range []bool{false, true} {
			judge := "invariants"
			if clientOnly {
				judge = "clients"
				if d.Invisible {
					continue
				}
			}
			t.Run(d.Name+"/"+judge, func(t *testing.T) {
				opt := Options{Seed: d.Seed, ClientOnly: clientOnly}
				d.Apply(&opt)
				var found *Report
				tried := 0
				RunMany(opt, limit, 0, func(r Report) bool {
					tried++
					// For the client's view insist on the checker's verdict; a
					// stuck or unrecoverable cluster does not count.
					if r.Err != nil && (!clientOnly || r.Verdict == linear.Violation && len(r.History) > 0 &&
						strings.Contains(r.Err.Error(), "linearizable")) {
						found = &r
					}
					return found == nil
				})
				if found == nil {
					t.Fatalf("not noticed in %d seeds", limit)
				}
				msg, _, _ := strings.Cut(found.Err.Error(), "\n")
				t.Logf("seed %d, after %d runs: %s", found.Seed, tried, msg)
			})
		}
	}
}

func TestDiskLosesOnlyUnsyncedData(t *testing.T) {
	lost, garbled := 0, 0
	for seed := range uint64(500) {
		d := newDisk(rand.New(rand.NewPCG(seed, 0)))
		f, _ := d.Create("a")
		f.Write([]byte("safe"))
		f.Sync()
		d.SyncDir()
		f.Write([]byte("maybe"))
		g, _ := d.Create("b")
		g.Write([]byte("x"))
		g.Sync() // content is safe, the name is not
		d.crash()
		a, err := d.ReadFile("a")
		if err != nil || !bytes.HasPrefix(a, []byte("safe")) {
			t.Fatalf("seed %d: synced data lost: %q, %v", seed, a, err)
		}
		if !bytes.HasPrefix([]byte("safemaybe"), a) {
			garbled++
		}
		if _, err := d.ReadFile("b"); err != nil {
			lost++
		}
	}
	if lost == 0 || lost == 500 || garbled == 0 {
		t.Errorf("lost names %d, garbled tails %d", lost, garbled)
	}
}
