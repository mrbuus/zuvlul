package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mrbuus/zuvlul/raft"
)

// The peer protocol is a stream of frames: length u32, CRC-32C u32, payload.
// The first frame of a connection introduces the sender; each later one is an
// encoded raft.Message. Connections carry messages one way only.
const (
	hello         = "zuvlul-peer-1"
	maxPeerFrame  = 1 << 30
	maxHelloFrame = 4 << 10
	sendQueue     = 4096
	writeTimeout  = 10 * time.Second
	dialTimeout   = time.Second
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// transport moves Raft messages over TCP. It may drop messages at any time;
// Raft repeats whatever matters.
type transport struct {
	cluster string
	id      uint64
	addr    string // what peers should dial
	log     *slog.Logger
	inbox   chan<- raft.Message
	cut     atomic.Bool // demo: pretend the network cable is out
	lost    atomic.Uint64

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	ln     net.Listener

	mu    sync.Mutex
	peers map[uint64]*peer
	conns map[net.Conn]struct{}
}

type peer struct {
	id    uint64
	addr  atomic.Pointer[string]
	queue chan raft.Message
}

func newTransport(cluster string, id uint64, addr string, ln net.Listener, inbox chan<- raft.Message, log *slog.Logger) *transport {
	ctx, cancel := context.WithCancel(context.Background())
	t := &transport{cluster: cluster, id: id, addr: addr, log: log, inbox: inbox, ln: ln, ctx: ctx, cancel: cancel,
		peers: map[uint64]*peer{}, conns: map[net.Conn]struct{}{}}
	t.wg.Go(t.accept)
	return t
}

// learn records where a peer can be reached.
func (t *transport) learn(id uint64, addr string) {
	if id == t.id || addr == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.ctx.Err() != nil {
		return
	}
	p := t.peers[id]
	if p == nil {
		p = &peer{id: id, queue: make(chan raft.Message, sendQueue)}
		t.peers[id] = p
		p.addr.Store(&addr)
		t.wg.Go(func() { t.sendLoop(p) })
	}
	p.addr.Store(&addr)
}

// send queues a message without ever blocking.
func (t *transport) send(m raft.Message) {
	t.mu.Lock()
	p := t.peers[m.To]
	t.mu.Unlock()
	if p == nil || t.cut.Load() {
		t.lost.Add(1)
		return
	}
	select {
	case p.queue <- m:
	default:
		t.lost.Add(1)
	}
}

func (t *transport) sendLoop(p *peer) {
	backoff := 50 * time.Millisecond
	for {
		select {
		case <-t.ctx.Done():
			return
		case m := <-p.queue:
			err := t.stream(p, m, func() { backoff = 50 * time.Millisecond })
			if t.ctx.Err() != nil {
				return
			}
			t.log.Debug("peer connection ended", "peer", p.id, "err", err)
			// Whatever is queued is stale by the time the peer is back.
			wait := time.After(backoff)
			backoff = min(2*backoff, time.Second)
		drain:
			for {
				select {
				case <-t.ctx.Done():
					return
				case <-p.queue:
					t.lost.Add(1)
				case <-wait:
					break drain
				}
			}
		}
	}
}

// stream dials the peer and sends until something fails.
func (t *transport) stream(p *peer, first raft.Message, connected func()) error {
	addr := *p.addr.Load()
	d := net.Dialer{Timeout: dialTimeout}
	conn, err := d.DialContext(t.ctx, "tcp", addr)
	if err != nil {
		return err
	}
	if !t.track(conn) {
		return net.ErrClosed
	}
	defer t.untrack(conn)
	w := bufio.NewWriterSize(conn, 64<<10)
	intro := raft.AppendBytes(nil, []byte(hello))
	intro = raft.AppendBytes(intro, []byte(t.cluster))
	intro = binary.AppendUvarint(intro, t.id)
	intro = raft.AppendBytes(intro, []byte(t.addr))
	if err := writeFrame(w, intro); err != nil {
		return err
	}
	connected()
	var buf []byte
	m := first
	for {
		buf = raft.AppendMessage(buf[:0], m)
		conn.SetWriteDeadline(time.Now().Add(writeTimeout))
		if err := writeFrame(w, buf); err != nil {
			return err
		}
		if cap(buf) > 4<<20 {
			buf = nil
		}
		select {
		case m = <-p.queue:
			continue
		default:
		}
		if err := w.Flush(); err != nil {
			return err
		}
		select {
		case <-t.ctx.Done():
			return t.ctx.Err()
		case m = <-p.queue:
		}
		if *p.addr.Load() != addr {
			return errors.New("peer address changed")
		}
	}
}

func (t *transport) accept() {
	for {
		conn, err := t.ln.Accept()
		if err != nil {
			if t.ctx.Err() != nil {
				return
			}
			t.log.Warn("accept", "err", err)
			time.Sleep(50 * time.Millisecond)
			continue
		}
		if !t.track(conn) {
			return
		}
		t.wg.Go(func() {
			defer t.untrack(conn)
			if err := t.receive(conn); err != nil && t.ctx.Err() == nil && !errors.Is(err, io.EOF) {
				t.log.Debug("incoming connection ended", "from", conn.RemoteAddr(), "err", err)
			}
		})
	}
}

func (t *transport) receive(conn net.Conn) error {
	r := bufio.NewReaderSize(conn, 64<<10)
	conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	intro, err := readFrame(r, maxHelloFrame)
	if err != nil {
		return err
	}
	conn.SetReadDeadline(time.Time{})
	d := raft.NewDecoder(intro)
	proto, cluster, from, addr := string(d.Bytes()), string(d.Bytes()), d.Uint(), string(d.Bytes())
	switch {
	case d.Err() != nil || proto != hello:
		return errors.New("not a zuvlul peer")
	case cluster != t.cluster:
		return fmt.Errorf("peer belongs to cluster %q", cluster)
	}
	// A server that is just joining has an empty member list; this is how it
	// learns where to send its answers.
	t.learn(from, addr)
	for {
		b, err := readFrame(r, maxPeerFrame)
		if err != nil {
			return err
		}
		m, err := raft.DecodeMessage(b)
		if err != nil {
			return err
		}
		if m.From != from {
			return fmt.Errorf("server %d sent a message as %d", from, m.From)
		}
		if t.cut.Load() {
			continue
		}
		select {
		case t.inbox <- m:
		case <-t.ctx.Done():
			return t.ctx.Err()
		}
	}
}

func writeFrame(w io.Writer, b []byte) error {
	var h [8]byte
	if len(b) > maxPeerFrame {
		return fmt.Errorf("message of %d bytes is too large to send", len(b))
	}
	binary.LittleEndian.PutUint32(h[:], uint32(len(b)))
	binary.LittleEndian.PutUint32(h[4:], crc32.Checksum(b, castagnoli))
	if _, err := w.Write(h[:]); err != nil {
		return err
	}
	_, err := w.Write(b)
	return err
}

func readFrame(r io.Reader, limit uint32) ([]byte, error) {
	var h [8]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return nil, err
	}
	n := binary.LittleEndian.Uint32(h[:])
	if n > limit {
		return nil, fmt.Errorf("frame of %d bytes is too large", n)
	}
	// Grow with the data instead of trusting the length for one allocation.
	var buf bytes.Buffer
	buf.Grow(int(min(n, 64<<10)))
	if _, err := io.CopyN(&buf, r, int64(n)); err != nil {
		return nil, err
	}
	if crc32.Checksum(buf.Bytes(), castagnoli) != binary.LittleEndian.Uint32(h[4:]) {
		return nil, errors.New("frame checksum mismatch")
	}
	return buf.Bytes(), nil
}

func (t *transport) track(c net.Conn) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.ctx.Err() != nil {
		c.Close()
		return false
	}
	t.conns[c] = struct{}{}
	return true
}

func (t *transport) untrack(c net.Conn) {
	c.Close()
	t.mu.Lock()
	delete(t.conns, c)
	t.mu.Unlock()
}

func (t *transport) close() {
	t.mu.Lock()
	t.cancel()
	t.ln.Close()
	for c := range t.conns {
		c.Close()
	}
	t.mu.Unlock()
	t.wg.Wait()
}
