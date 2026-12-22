package main

import (
	"context"
	"flag"
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mrbuus/zuvlul/client"
)

func bench(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("bench", flag.ExitOnError)
	servers := fs.String("servers", defaultServers, "client addresses of the cluster")
	list := fs.String("clients", "1,8,64", "numbers of concurrent clients to try")
	dur := fs.Duration("duration", 5*time.Second, "length of each measurement")
	size := fs.Int("size", 100, "value size in bytes")
	keys := fs.Int("keys", 1000, "number of keys")
	reads := fs.String("reads", "0,100", "percentages of reads to try")
	fs.Parse(args)

	fmt.Printf("%7s %7s %10s %9s %9s %9s %9s %7s\n", "clients", "reads", "ops/s", "p50 ms", "p95 ms", "p99 ms", "max ms", "errors")
	for _, rs := range strings.Split(*reads, ",") {
		pct, err := strconv.Atoi(rs)
		if err != nil {
			return err
		}
		for _, cs := range strings.Split(*list, ",") {
			n, err := strconv.Atoi(cs)
			if err != nil || n < 1 {
				return fmt.Errorf("bad number of clients %q", cs)
			}
			if err := benchOnce(ctx, strings.Split(*servers, ","), n, pct, *dur, *size, *keys); err != nil {
				return err
			}
		}
	}
	return nil
}

func benchOnce(ctx context.Context, servers []string, clients, readPct int, dur time.Duration, size, keys int) error {
	value := make([]byte, size)
	for i := range value {
		value[i] = byte(rand.Uint32())
	}
	all := make([][]time.Duration, clients)
	errs := make([]int, clients)
	ready := make(chan error, clients)
	begin := make(chan struct{})
	var end time.Time
	var wg sync.WaitGroup
	for i := range clients {
		wg.Go(func() {
			c := client.New(servers...)
			defer c.Close()
			// Finding the leader and opening a session is not part of the test.
			warm, cancel := context.WithTimeout(ctx, 10*time.Second)
			ready <- c.Put(warm, fmt.Sprint("bench/", i%keys), value)
			cancel()
			<-begin
			for time.Now().Before(end) && ctx.Err() == nil {
				key := fmt.Sprint("bench/", rand.IntN(keys))
				read := rand.IntN(100) < readPct
				t0 := time.Now()
				var err error
				if read {
					_, _, err = c.Get(ctx, key)
				} else {
					err = c.Put(ctx, key, value)
				}
				if err != nil {
					errs[i]++
					continue
				}
				all[i] = append(all[i], time.Since(t0))
			}
		})
	}
	var firstErr error
	for range clients {
		if err := <-ready; err != nil && firstErr == nil {
			firstErr = err
		}
	}
	t0 := time.Now()
	if firstErr == nil {
		end = t0.Add(dur)
	}
	close(begin)
	wg.Wait()
	if firstErr != nil {
		return firstErr
	}
	elapsed := time.Since(t0)
	lat := slices.Concat(all...)
	if len(lat) == 0 {
		return fmt.Errorf("no operation succeeded")
	}
	slices.Sort(lat)
	bad := 0
	for _, e := range errs {
		bad += e
	}
	at := func(q float64) float64 { return lat[int(q*float64(len(lat)-1))].Seconds() * 1000 }
	fmt.Printf("%7d %6d%% %10.0f %9.2f %9.2f %9.2f %9.2f %7d\n", clients, readPct,
		float64(len(lat))/elapsed.Seconds(), at(.5), at(.95), at(.99), at(1), bad)
	return nil
}
