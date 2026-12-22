// Package server runs one replica as a network service: it supplies the
// goroutines, clocks, sockets and files that the deterministic packages avoid.
//
// One goroutine owns the replica. It gathers whatever input is waiting, lets
// the replica process it as one batch (one fsync), and then delivers messages
// and answers. Everything else talks to it through channels.
package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/mrbuus/zuvlul/api"
	"github.com/mrbuus/zuvlul/kv"
	"github.com/mrbuus/zuvlul/raft"
	"github.com/mrbuus/zuvlul/replica"
)

// Config describes one server.
type Config struct {
	ID      uint64
	Cluster string // servers of different clusters refuse each other
	Dir     string
	// PeerAddr and ClientAddr are both listened on and advertised.
	PeerAddr   string
	ClientAddr string
	// Bootstrap is the founding member list, equal on all founders. Leave it
	// empty for a server that will be added to a running cluster.
	Bootstrap     []raft.Member
	Tick          time.Duration // default 50ms; elections take 10 to 20 ticks
	SnapshotEvery uint64
	// Demo enables an endpoint that cuts a server off from its peers.
	Demo bool
	Log  *slog.Logger
}

const (
	maxBatch  = 1024 // inputs handled per fsync
	maxEvents = 40
)

type call struct {
	// start runs on the main loop and must lead to one reply with the id.
	start func(r *replica.Replica, id uint64)
	reply chan replica.Reply
	// cancel, if set, withdraws the call that uses that channel.
	cancel bool
}

// Server is a running server.
type Server struct {
	cfg   Config
	log   *slog.Logger
	rep   *replica.Replica
	trans *transport
	http  *http.Server
	lock  *os.File

	inbox   chan raft.Message
	calls   chan call
	inspect chan func()
	stop    chan struct{}
	done    chan struct{}
	once    sync.Once
	err     error // valid after done is closed

	// owned by the main loop
	callers map[uint64]chan replica.Reply
	ids     map[chan replica.Reply]uint64
	nextID  uint64
	members []raft.Member
	events  []api.Event
	last    api.Event
}

// Start opens the data directory, binds the ports and begins to serve.
func Start(cfg Config) (*Server, error) {
	if cfg.Tick == 0 {
		cfg.Tick = 50 * time.Millisecond
	}
	if cfg.Log == nil {
		cfg.Log = slog.New(slog.DiscardHandler)
	}
	if cfg.Cluster == "" {
		cfg.Cluster = "zuvlul"
	}
	s := &Server{cfg: cfg, log: cfg.Log.With("server", cfg.ID),
		inbox: make(chan raft.Message, 4096), calls: make(chan call, 4096), inspect: make(chan func()),
		stop: make(chan struct{}), done: make(chan struct{}),
		callers: map[uint64]chan replica.Reply{}, ids: map[chan replica.Reply]uint64{}}
	fs, lock, err := openDir(cfg.Dir, cfg.Cluster, cfg.ID)
	if err != nil {
		return nil, err
	}
	s.lock = lock
	s.rep, err = replica.Open(replica.Config{
		Raft:      raft.Config{ID: cfg.ID, Seed: rand.Uint64()},
		Bootstrap: cfg.Bootstrap, SnapshotEvery: cfg.SnapshotEvery,
	}, fs)
	if err != nil {
		lock.Close()
		return nil, err
	}
	peerLn, err := net.Listen("tcp", cfg.PeerAddr)
	if err != nil {
		return nil, errors.Join(err, s.rep.Close(), lock.Close())
	}
	clientLn, err := net.Listen("tcp", cfg.ClientAddr)
	if err != nil {
		return nil, errors.Join(err, peerLn.Close(), s.rep.Close(), lock.Close())
	}
	if n := s.rep.TornBytes(); n > 0 {
		s.log.Warn("removed an unfinished write from the end of the log", "bytes", n)
	}
	s.trans = newTransport(cfg.Cluster, cfg.ID, cfg.PeerAddr, peerLn, s.inbox, s.log)
	s.http = &http.Server{Handler: s.handler(), ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: 30 * time.Second, IdleTimeout: 2 * time.Minute}
	s.noteChanges()
	go s.run()
	go s.http.Serve(clientLn) // returns when closed
	return s, nil
}

// Done is closed when the server has stopped, by Close or because its disk
// failed. Err then tells which.
func (s *Server) Done() <-chan struct{} { return s.done }

// Err returns the reason for stopping, or nil after a plain Close.
func (s *Server) Err() error {
	<-s.done
	return s.err
}

// Close stops the server. Nothing is flushed, because nothing that was
// acknowledged is ever unflushed.
func (s *Server) Close() error {
	s.once.Do(func() { close(s.stop) })
	return s.Err()
}

func (s *Server) run() {
	ticker := time.NewTicker(s.cfg.Tick)
	defer ticker.Stop()
	for {
		select {
		case <-s.stop:
			s.shutdown(nil)
			return
		case <-ticker.C:
			s.rep.Tick()
		case m := <-s.inbox:
			s.rep.Step(m)
		case c := <-s.calls:
			s.begin(c)
		case f := <-s.inspect:
			f()
			continue
		}
		s.gather()
		out, err := s.rep.Process()
		if err != nil {
			s.log.Error("storage failed, stopping", "err", err)
			s.shutdown(err)
			return
		}
		s.noteChanges()
		for _, m := range out.Messages {
			s.trans.send(m)
		}
		for _, r := range out.Replies {
			s.answer(r)
		}
	}
}

// gather takes more waiting input, so that one fsync serves all of it.
func (s *Server) gather() {
	for range maxBatch {
		select {
		case m := <-s.inbox:
			s.rep.Step(m)
		case c := <-s.calls:
			s.begin(c)
		default:
			return
		}
	}
}

func (s *Server) begin(c call) {
	if c.cancel {
		if id, ok := s.ids[c.reply]; ok {
			s.rep.Forget(id)
			delete(s.callers, id)
			delete(s.ids, c.reply)
		}
		return
	}
	s.nextID++
	s.callers[s.nextID] = c.reply
	s.ids[c.reply] = s.nextID
	c.start(s.rep, s.nextID)
}

func (s *Server) answer(r replica.Reply) {
	if ch, ok := s.callers[r.ID]; ok {
		delete(s.callers, r.ID)
		delete(s.ids, ch)
		ch <- r // has room for one
	}
}

func (s *Server) shutdown(err error) {
	s.once.Do(func() { close(s.stop) })
	s.trans.close()
	s.http.Close()
	s.err = errors.Join(err, s.rep.Close(), s.lock.Close())
	close(s.done)
}

// noteChanges reacts to new members and records role changes.
func (s *Server) noteChanges() {
	node := s.rep.Node()
	if ms := node.Members(); !slices.Equal(ms, s.members) {
		s.members = slices.Clone(ms)
		for _, m := range ms {
			s.trans.learn(m.ID, m.PeerAddr)
		}
		s.log.Info("membership", "members", len(ms))
	}
	now := api.Event{Term: node.HardState().Term, Role: node.Role().String(), Leader: node.Leader()}
	if now == s.last {
		return
	}
	s.last = now
	s.log.Info("role", "role", now.Role, "term", now.Term, "leader", now.Leader)
	now.TimeMS = time.Now().UnixMilli()
	s.events = append(s.events, now)
	if len(s.events) > maxEvents {
		s.events = slices.Clone(s.events[len(s.events)-maxEvents:])
	}
}

// do runs one request on the main loop and waits for its answer.
func (s *Server) do(ctx context.Context, start func(r *replica.Replica, id uint64)) (kv.Result, error) {
	ch := make(chan replica.Reply, 1)
	select {
	case s.calls <- call{start: start, reply: ch}:
	case <-s.stop:
		return kv.Result{}, replica.ErrUnknown
	case <-ctx.Done():
		return kv.Result{}, replica.ErrUnknown
	}
	select {
	case r := <-ch:
		return r.Result, r.Err
	case <-s.done:
	case <-ctx.Done():
		select {
		case s.calls <- call{reply: ch, cancel: true}:
		case <-s.done:
		}
	}
	return kv.Result{}, replica.ErrUnknown
}

// Status reports the server's state.
func (s *Server) Status() (api.Status, error) {
	var out api.Status
	ready := make(chan struct{})
	select {
	case s.inspect <- func() { out = s.status(); close(ready) }:
		<-ready
		return out, nil
	case <-s.done:
		return out, errors.New("server stopped")
	}
}

func (s *Server) status() api.Status {
	const shown = 14
	st := s.rep.Node().Status()
	out := api.Status{ID: st.ID, Cluster: s.cfg.Cluster, Role: st.Role.String(), Term: st.Term, Vote: st.Vote,
		Leader: st.Leader, First: st.First, Last: st.Last, Commit: st.Commit, Applied: s.rep.Applied(),
		Snapshot: st.Snapshot, LogBytes: s.rep.LogBytes(), Keys: s.rep.State().Len(),
		Elapsed: st.Elapsed, Timeout: st.Timeout, TickMS: s.cfg.Tick.Milliseconds(), Demo: s.cfg.Demo,
		Isolated: s.trans.cut.Load(), Members: st.Members, Peers: st.Peers,
		Events: slices.Clone(s.events), LostSends: s.trans.lost.Load()}
	from := st.First - 1
	if st.Last > shown {
		from = max(from, st.Last-shown)
	}
	for _, e := range s.rep.Node().EntriesAfter(from) {
		out.Entries = append(out.Entries, api.LogEntry{Index: e.Index, Term: e.Term, Text: describe(e)})
	}
	return out
}

func describe(e raft.Entry) string {
	switch e.Type {
	case raft.EntryNoop:
		return "new leader"
	case raft.EntryConfig:
		ms, _ := raft.DecodeMembers(e.Data)
		ids := make([]uint64, 0, len(ms))
		for _, m := range ms {
			ids = append(ids, m.ID)
		}
		return fmt.Sprintf("members %v", ids)
	}
	c, err := kv.DecodeCommand(e.Data)
	if err != nil {
		return "?"
	}
	key := c.Key
	if len(key) > 24 {
		key = key[:24] + "..."
	}
	switch c.Op {
	case kv.OpRegister:
		return "new session"
	case kv.OpPut:
		return "put " + key
	case kv.OpDelete:
		return "delete " + key
	}
	return "cas " + key
}
