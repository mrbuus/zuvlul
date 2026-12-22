// Command zuvlul is the server, the command line client, the load generator
// and the simulator in one binary.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/mrbuus/zuvlul/api"
	"github.com/mrbuus/zuvlul/client"
	"github.com/mrbuus/zuvlul/raft"
	"github.com/mrbuus/zuvlul/server"
)

const usage = `zuvlul: a replicated key-value store

server:
  zuvlul serve -id N -dir DIR -cluster-members LIST     start a founding server
  zuvlul serve -id N -dir DIR -join -peer A -client A   start a server to be added

client (all take -servers host:port,host:port and -timeout):
  zuvlul get KEY
  zuvlul put KEY VALUE             VALUE "-" reads standard input
  zuvlul del KEY
  zuvlul cas KEY OLD NEW           write NEW only if the key holds OLD
  zuvlul create KEY VALUE          write only if the key does not exist
  zuvlul status
  zuvlul member-add ID PEER_ADDR CLIENT_ADDR
  zuvlul member-remove ID

tools:
  zuvlul bench                     measure throughput and latency
  zuvlul sim                       run the deterministic simulator

LIST is ID=PEER_ADDR/CLIENT_ADDR,... and is the same on all founders.
Run a command with -h for its flags.
`

// errNo is a definite negative answer: exit status 1 without a message.
var errNo = errors.New("no")

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	cmd, args := os.Args[1], os.Args[2:]
	var err error
	switch cmd {
	case "serve":
		err = serve(ctx, args)
	case "bench":
		err = bench(ctx, args)
	case "sim":
		err = simulate(args)
	case "help", "-h", "--help":
		fmt.Print(usage)
	default:
		err = runClient(ctx, cmd, args)
	}
	switch {
	case errors.Is(err, errNo):
		os.Exit(1)
	case err != nil:
		fmt.Fprintln(os.Stderr, "zuvlul:", err)
		os.Exit(2)
	}
}

func parseMembers(s string) ([]raft.Member, error) {
	var ms []raft.Member
	seen := map[uint64]bool{}
	for _, part := range strings.Split(s, ",") {
		id, addrs, ok1 := strings.Cut(part, "=")
		peer, cl, ok2 := strings.Cut(addrs, "/")
		n, err := strconv.ParseUint(id, 10, 64)
		if !ok1 || !ok2 || err != nil || n == 0 || seen[n] {
			return nil, fmt.Errorf("bad member %q, want ID=PEER_ADDR/CLIENT_ADDR with distinct IDs", part)
		}
		seen[n] = true
		ms = append(ms, raft.Member{ID: n, PeerAddr: peer, ClientAddr: cl})
	}
	return ms, nil
}

func isLoopback(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	ip := net.ParseIP(host)
	return host == "localhost" || (ip != nil && ip.IsLoopback())
}

func serve(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	id := fs.Uint64("id", 0, "server ID, 1 or more, never reused in a cluster")
	dir := fs.String("dir", "", "data directory (default ./data/ID)")
	list := fs.String("cluster-members", "", "founding members: ID=PEER_ADDR/CLIENT_ADDR,...")
	join := fs.Bool("join", false, "wait to be added to a running cluster")
	peer := fs.String("peer", "", "peer address, with -join")
	cl := fs.String("client", "", "client address, with -join")
	name := fs.String("cluster", "zuvlul", "cluster name; servers of other clusters are refused")
	tick := fs.Duration("tick", 50*time.Millisecond, "clock tick; elections start after 10 to 20 ticks of silence")
	snap := fs.Uint64("snapshot-every", 10000, "entries between snapshots")
	demo := fs.Bool("demo", false, "let the web page cut servers off (do not use in earnest)")
	insecure := fs.Bool("insecure-expose", false, "allow addresses other than loopback; there is no encryption or authentication")
	verbose := fs.Bool("v", false, "debug logging")
	fs.Parse(args)

	cfg := server.Config{ID: *id, Cluster: *name, Dir: *dir, Tick: *tick, SnapshotEvery: *snap, Demo: *demo}
	if cfg.ID == 0 {
		return errors.New("-id is required")
	}
	if cfg.Dir == "" {
		cfg.Dir = filepath.Join("data", strconv.FormatUint(cfg.ID, 10))
	}
	if *join {
		if *list != "" || *peer == "" || *cl == "" {
			return errors.New("-join needs -peer and -client, and excludes -cluster-members")
		}
		cfg.PeerAddr, cfg.ClientAddr = *peer, *cl
	} else {
		ms, err := parseMembers(*list)
		if err != nil {
			return err
		}
		for _, m := range ms {
			if m.ID == cfg.ID {
				cfg.PeerAddr, cfg.ClientAddr = m.PeerAddr, m.ClientAddr
			}
		}
		if cfg.PeerAddr == "" {
			return fmt.Errorf("server %d is not in -cluster-members", cfg.ID)
		}
		cfg.Bootstrap = ms
	}
	for _, a := range []string{cfg.PeerAddr, cfg.ClientAddr} {
		if !isLoopback(a) && !*insecure {
			return fmt.Errorf("%s is not a loopback address; zuvlul has no TLS and no authentication, so anyone who can reach it can read and change everything. Pass -insecure-expose if the network is trusted", a)
		}
	}
	level := slog.LevelInfo
	if *verbose {
		level = slog.LevelDebug
	}
	cfg.Log = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	s, err := server.Start(cfg)
	if err != nil {
		return err
	}
	cfg.Log.Info("ready", "server", cfg.ID, "page", "http://"+cfg.ClientAddr+"/", "peers", cfg.PeerAddr)
	select {
	case <-ctx.Done():
		return s.Close()
	case <-s.Done():
		return s.Err()
	}
}

const defaultServers = "127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003"

func runClient(ctx context.Context, cmd string, args []string) error {
	want, ok := map[string]int{"get": 1, "put": 2, "del": 1, "cas": 3, "create": 2, "status": 0,
		"member-add": 3, "member-remove": 1}[cmd]
	if !ok {
		fmt.Fprint(os.Stderr, usage)
		return fmt.Errorf("unknown command %q", cmd)
	}
	fs := flag.NewFlagSet(cmd, flag.ExitOnError)
	servers := fs.String("servers", defaultServers, "client addresses of the cluster")
	timeout := fs.Duration("timeout", 10*time.Second, "give up after this long")
	fs.Parse(args)
	if fs.NArg() != want {
		return fmt.Errorf("%s takes %d arguments, got %d", cmd, want, fs.NArg())
	}
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	c := client.New(strings.Split(*servers, ",")...)
	arg := fs.Arg
	value := func(i int) ([]byte, error) {
		if arg(i) == "-" {
			return io.ReadAll(os.Stdin)
		}
		return []byte(arg(i)), nil
	}
	swapped := func(r api.Result, err error) error {
		switch {
		case err != nil:
			return err
		case r.OK:
			fmt.Println("ok")
			return nil
		case r.Found:
			fmt.Printf("not written, the key holds %q\n", r.Value)
		default:
			fmt.Println("not written, the key does not exist")
		}
		return errNo
	}

	switch cmd {
	case "get":
		v, found, err := c.Get(ctx, arg(0))
		if err != nil {
			return err
		}
		if !found {
			fmt.Fprintln(os.Stderr, "no such key")
			return errNo
		}
		os.Stdout.Write(append(v, '\n'))
		return nil
	case "put":
		v, err := value(1)
		if err != nil {
			return err
		}
		if err := c.Put(ctx, arg(0), v); err != nil {
			return err
		}
	case "del":
		existed, err := c.Delete(ctx, arg(0))
		if err != nil {
			return err
		}
		if !existed {
			fmt.Fprintln(os.Stderr, "no such key")
			return errNo
		}
	case "cas":
		v, err := value(2)
		if err != nil {
			return err
		}
		return swapped(c.CAS(ctx, arg(0), []byte(arg(1)), v))
	case "create":
		v, err := value(1)
		if err != nil {
			return err
		}
		return swapped(c.Create(ctx, arg(0), v))
	case "status":
		return status(ctx, c)
	case "member-add", "member-remove":
		id, err := strconv.ParseUint(arg(0), 10, 64)
		if err != nil {
			return fmt.Errorf("bad server ID %q", arg(0))
		}
		if cmd == "member-remove" {
			err = c.RemoveMember(ctx, id)
		} else {
			err = c.AddMember(ctx, raft.Member{ID: id, PeerAddr: arg(1), ClientAddr: arg(2)})
		}
		if err != nil {
			return err
		}
	}
	fmt.Println("ok")
	return nil
}

func status(ctx context.Context, c *client.Client) error {
	v, err := c.Cluster(ctx)
	if err != nil {
		return err
	}
	fmt.Printf("%-7s %-14s %6s %9s %9s %9s %10s %8s\n", "server", "role", "term", "last", "commit", "snapshot", "log bytes", "keys")
	for _, n := range v.Nodes {
		s := n.Status
		if s == nil {
			fmt.Printf("%-7d %s\n", n.ID, n.Error)
			continue
		}
		role := s.Role
		if s.Isolated {
			role += "*"
		}
		fmt.Printf("%-7d %-14s %6d %9d %9d %9d %10d %8d\n", s.ID, role, s.Term, s.Last, s.Commit, s.Snapshot, s.LogBytes, s.Keys)
	}
	return nil
}
