package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"runtime/debug"
	"time"

	"github.com/mrbuus/zuvlul/linear"
	"github.com/mrbuus/zuvlul/sim"
)

func simulate(args []string) error {
	fs := flag.NewFlagSet("sim", flag.ExitOnError)
	start := fs.Uint64("start", 0, "first seed")
	n := fs.Uint64("seeds", 1000, "number of seeds")
	workers := fs.Int("workers", 2, "parallel runs")
	defect := fs.String("defect", "", `plant a defect by name; "list" shows them, "all" measures how often each is noticed`)
	clientOnly := fs.Bool("client-only", false, "judge only what clients saw")
	trace := fs.Bool("trace", false, "print every event (use with -seeds 1)")
	fs.Parse(args)
	debug.SetGCPercent(400) // runs are short and make a lot of garbage

	opt := sim.Options{Seed: *start, ClientOnly: *clientOnly}
	switch *defect {
	case "":
	case "list":
		for _, d := range sim.Defects {
			fmt.Printf("%-16s rule removed: %s\n", d.Name, d.Removed)
		}
		return nil
	case "all":
		return measureDefects(opt, *n, *workers)
	default:
		found := false
		for _, d := range sim.Defects {
			if d.Name == *defect {
				d.Apply(&opt)
				found = true
			}
		}
		if !found {
			return fmt.Errorf("no defect %q, try -defect list", *defect)
		}
	}
	if *trace {
		opt.Trace = os.Stdout
		*workers = 1
	}
	begin := time.Now()
	var sum sim.Stats
	failures, gaveUp := 0, 0
	sim.RunMany(opt, *n, *workers, func(r sim.Report) bool {
		sum.Add(r.Stats)
		if r.Verdict == linear.GaveUp {
			gaveUp++
		}
		if r.Err != nil {
			failures++
			fmt.Printf("seed %d: %v\n", r.Seed, r.Err)
		}
		return failures < 10
	})
	fmt.Printf("%d seeds in %.1fs, %d failures, %d histories too hard to check\n", *n, time.Since(begin).Seconds(), failures, gaveUp)
	fmt.Printf("%+v\n", sum)
	if failures > 0 {
		return errors.New("safety or liveness violated; add -start SEED -seeds 1 -trace to replay")
	}
	return nil
}

func measureDefects(base sim.Options, n uint64, workers int) error {
	fmt.Printf("seeds %d to %d, number of runs that fail\n%-16s %12s %12s\n", base.Seed, base.Seed+n-1, "defect", "invariants", "client view")
	all := append([]sim.Defect{{Name: "(none)", Apply: func(*sim.Options) {}}}, sim.Defects...)
	for _, d := range all {
		var counts [2]int
		for i, clientOnly := range []bool{false, true} {
			opt := base
			opt.ClientOnly = clientOnly
			d.Apply(&opt)
			sim.RunMany(opt, n, workers, func(r sim.Report) bool {
				if r.Err != nil {
					counts[i]++
				}
				return true
			})
		}
		fmt.Printf("%-16s %12d %12d\n", d.Name, counts[0], counts[1])
	}
	return nil
}
