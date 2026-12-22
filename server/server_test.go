package server_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mrbuus/zuvlul/api"
	"github.com/mrbuus/zuvlul/client"
	"github.com/mrbuus/zuvlul/linear"
	"github.com/mrbuus/zuvlul/raft"
	"github.com/mrbuus/zuvlul/server"
)

type cluster struct {
	t       *testing.T
	cfgs    []server.Config
	servers []*server.Server // nil while stopped
	addrs   []string
}

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

// newCluster starts founders servers and prepares extra ones that may join.
func newCluster(t *testing.T, founders, extra int) *cluster {
	c := &cluster{t: t}
	var ms []raft.Member
	for i := range founders + extra {
		m := raft.Member{ID: uint64(i + 1), PeerAddr: freeAddr(t), ClientAddr: freeAddr(t)}
		c.cfgs = append(c.cfgs, server.Config{ID: m.ID, Cluster: "test", Dir: t.TempDir(), PeerAddr: m.PeerAddr,
			ClientAddr: m.ClientAddr, Tick: 20 * time.Millisecond, SnapshotEvery: 200, Demo: true})
		c.addrs = append(c.addrs, m.ClientAddr)
		if i < founders {
			ms = append(ms, m)
		}
	}
	c.servers = make([]*server.Server, founders+extra)
	for i := range c.cfgs {
		if i < founders {
			c.cfgs[i].Bootstrap = ms
		}
		c.start(i)
	}
	t.Cleanup(func() {
		for i := range c.servers {
			c.stop(i)
		}
	})
	return c
}

func (c *cluster) start(i int) {
	c.t.Helper()
	s, err := server.Start(c.cfgs[i])
	if err != nil {
		c.t.Fatal(err)
	}
	c.servers[i] = s
}

func (c *cluster) stop(i int) {
	if c.servers[i] != nil {
		if err := c.servers[i].Close(); err != nil {
			c.t.Errorf("server %d: %v", i+1, err)
		}
		c.servers[i] = nil
	}
}

func (c *cluster) leader() int {
	c.t.Helper()
	for range 500 {
		for i, s := range c.servers {
			if s == nil {
				continue
			}
			if st, err := s.Status(); err == nil && st.Role == "leader" {
				return i
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatal("no leader")
	return 0
}

func testContext(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestClientOperations(t *testing.T) {
	c := newCluster(t, 3, 0)
	cl, ctx := client.New(c.addrs...), testContext(t)
	if _, found, err := cl.Get(ctx, "a/b"); err != nil || found {
		t.Fatalf("found %t, %v", found, err)
	}
	for _, key := range []string{"a/b", ".", "..", "зөвлөл", "a b?c=%2F"} {
		check(t, cl.Put(ctx, key, []byte("1")))
		r, err := cl.CAS(ctx, key, []byte("0"), []byte("2"))
		if err != nil || r.OK || string(r.Value) != "1" {
			t.Fatalf("%q: failed cas gave %+v, %v", key, r, err)
		}
		if r, err = cl.CAS(ctx, key, []byte("1"), []byte("2")); err != nil || !r.OK {
			t.Fatalf("%q: cas gave %+v, %v", key, r, err)
		}
		if v, found, err := cl.Get(ctx, key); err != nil || !found || string(v) != "2" {
			t.Fatalf("%q: get %q %t %v", key, v, found, err)
		}
		if ok, err := cl.Delete(ctx, key); err != nil || !ok {
			t.Fatalf("%q: delete %t %v", key, ok, err)
		}
	}
	if err := cl.Put(ctx, "", nil); err == nil || errors.Is(err, client.ErrUnknown) {
		t.Errorf("empty key: %v", err)
	}
}

func TestPlainHTTP(t *testing.T) {
	c := newCluster(t, 3, 0)
	follower := c.addrs[(c.leader()+1)%3]
	do := func(method, path, contentType, host, body string) (int, string) {
		t.Helper()
		// The follower may not know the leader yet; that is a 503.
		for {
			req, err := http.NewRequest(method, "http://"+follower+path, strings.NewReader(body))
			check(t, err)
			req.Header.Set("Content-Type", contentType)
			if host != "" {
				req.Host = host
			}
			resp, err := http.DefaultClient.Do(req) // follows the redirect
			check(t, err)
			b, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode != http.StatusServiceUnavailable {
				return resp.StatusCode, string(b)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	if code, b := do("PUT", "/v1/kv/x", "text/plain", "", "hello"); code != 200 {
		t.Fatalf("put: %d %s", code, b)
	}
	if code, b := do("GET", "/v1/kv/x", "", "", ""); code != 200 || !strings.Contains(b, `"aGVsbG8="`) {
		t.Errorf("get: %d %s", code, b)
	}
	if code, b := do("GET", "/", "", "", ""); code != 200 || !strings.Contains(b, "<!doctype html>") {
		t.Errorf("page: %d", code)
	}
	if code, _ := do("GET", "/v1/status", "", "evil.example", ""); code != http.StatusForbidden {
		t.Errorf("foreign Host header: %d", code)
	}
	if code, _ := do("POST", "/v1/command", "text/plain", "", `{"op":"put","key":"x"}`); code != http.StatusUnsupportedMediaType {
		t.Errorf("simple cross-site POST: %d", code)
	}
	if code, _ := do("POST", "/v1/command", "application/json", "", `{"op":"nope"}`); code != http.StatusBadRequest {
		t.Errorf("unknown op: %d", code)
	}
	if code, _ := do("PUT", "/v1/kv/big", "", "", strings.Repeat("x", 1<<20+1)); code != http.StatusBadRequest {
		t.Errorf("oversized value: %d", code)
	}
}

// TestLinearizableUnderFailures runs clients over real sockets and files while
// servers are stopped, restarted and cut off, and checks the history they saw.
func TestLinearizableUnderFailures(t *testing.T) {
	c := newCluster(t, 3, 0)
	ctx := testContext(t)
	begin := time.Now()
	stop := make(chan struct{})
	var mu sync.Mutex
	var history []linear.KVOperation
	var wg sync.WaitGroup
	for id := range 6 {
		wg.Go(func() {
			cl := client.New(c.addrs...)
			cl.TryTimeout = 300 * time.Millisecond
			r := rand.New(rand.NewPCG(uint64(id), 5))
			saw := map[string]string{}
			for n := 0; ; n++ {
				select {
				case <-stop:
					return
				default:
				}
				in := linear.KVInput{Kind: linear.Kind(r.IntN(4)), Key: fmt.Sprint("k", r.IntN(4)), Value: fmt.Sprintf("%d.%d", id, n)}
				in.Expect = saw[in.Key]
				in.ExpectAbsent = in.Expect == ""
				op := linear.KVOperation{Client: id, Input: in}
				opCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
				op.Call = int64(time.Since(begin))
				var err error
				var res api.Result
				switch in.Kind {
				case linear.Get:
					var v []byte
					v, op.Output.Found, err = cl.Get(opCtx, in.Key)
					op.Output.Value = string(v)
					saw[in.Key] = string(v)
				case linear.Put:
					err = cl.Put(opCtx, in.Key, []byte(in.Value))
					saw[in.Key] = in.Value
				case linear.Delete:
					op.Output.OK, err = cl.Delete(opCtx, in.Key)
				case linear.CAS:
					if in.ExpectAbsent {
						res, err = cl.Create(opCtx, in.Key, []byte(in.Value))
					} else {
						res, err = cl.CAS(opCtx, in.Key, []byte(in.Expect), []byte(in.Value))
					}
					op.Output = linear.KVOutput{OK: res.OK, Found: res.Found, Value: string(res.Value)}
					saw[in.Key] = string(res.Value)
				}
				op.Return = int64(time.Since(begin))
				op.Pending = err != nil
				cancel()
				mu.Lock()
				history = append(history, op)
				mu.Unlock()
				time.Sleep(time.Duration(r.IntN(4)) * time.Millisecond)
			}
		})
	}
	isolate := func(i int, on bool) {
		req, _ := http.NewRequest("POST", fmt.Sprintf("http://%s/v1/demo/isolate?id=%d&on=%t", c.addrs[i], i+1, on), nil)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Error(err)
			return
		}
		resp.Body.Close()
	}
	for round := range 4 {
		time.Sleep(700 * time.Millisecond)
		l := c.leader()
		if round%2 == 0 {
			c.stop(l)
			time.Sleep(900 * time.Millisecond)
			c.start(l)
		} else {
			isolate(l, true)
			time.Sleep(900 * time.Millisecond)
			isolate(l, false)
		}
	}
	time.Sleep(500 * time.Millisecond)
	close(stop)
	wg.Wait()
	unknown := 0
	for _, op := range history {
		if op.Pending {
			unknown++
		}
	}
	t.Logf("%d operations, %d with unknown outcome", len(history), unknown)
	if len(history)-unknown < 200 {
		t.Errorf("too little progress to mean anything")
	}
	verdict, part := linear.CheckKV(history, 20_000_000)
	if verdict != linear.Linearizable {
		for _, op := range part {
			t.Log(linear.FormatKV(op))
		}
		t.Errorf("verdict: %v", verdict)
	}
}

func TestRestartKeepsData(t *testing.T) {
	c := newCluster(t, 3, 0)
	cl, ctx := client.New(c.addrs...), testContext(t)
	for i := range 300 { // more than SnapshotEvery
		check(t, cl.Put(ctx, fmt.Sprint("k", i), []byte(fmt.Sprint("v", i))))
	}
	for i := range 3 {
		c.stop(i)
	}
	for i := range 3 {
		c.start(i)
	}
	for _, i := range []int{0, 150, 299} {
		if v, _, err := cl.Get(ctx, fmt.Sprint("k", i)); err != nil || string(v) != fmt.Sprint("v", i) {
			t.Errorf("k%d = %q, %v", i, v, err)
		}
	}
	if st, _ := c.servers[0].Status(); st.Snapshot == 0 {
		t.Error("no snapshot was taken")
	}
}

func TestReplaceAServer(t *testing.T) {
	c := newCluster(t, 3, 1)
	cl, ctx := client.New(c.addrs[:3]...), testContext(t)
	for i := range 250 {
		check(t, cl.Put(ctx, fmt.Sprint("k", i%10), []byte("v")))
	}
	joiner := c.cfgs[3]
	check(t, cl.AddMember(ctx, raft.Member{ID: 4, PeerAddr: joiner.PeerAddr, ClientAddr: joiner.ClientAddr}))
	old := c.leader() // the hardest one to remove
	check(t, cl.RemoveMember(ctx, uint64(old+1)))
	c.stop(old)
	check(t, cl.Put(ctx, "after", []byte("x")))
	for range 200 {
		st, err := c.servers[3].Status()
		check(t, err)
		if len(st.Members) == 3 && st.Role != "pre-candidate" && st.Applied == st.Last && st.Keys == 11 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	st, _ := c.servers[3].Status()
	t.Errorf("new server did not catch up: %+v", st)
}

func TestDataDirectoryIsProtected(t *testing.T) {
	c := newCluster(t, 1, 0)
	cfg := c.cfgs[0]
	cfg.PeerAddr, cfg.ClientAddr = freeAddr(t), freeAddr(t)
	if _, err := server.Start(cfg); err == nil || !strings.Contains(err.Error(), "in use") {
		t.Errorf("second server on the same directory: %v", err)
	}
	c.stop(0)
	cfg.ID = 2
	if _, err := server.Start(cfg); err == nil || !strings.Contains(err.Error(), "belongs to") {
		t.Errorf("server 2 on the disk of server 1: %v", err)
	}
}
