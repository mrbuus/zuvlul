// Package client talks to a zuvlul cluster. It finds the leader, retries, and
// uses a session so that a retried write takes effect once.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/mrbuus/zuvlul/api"
	"github.com/mrbuus/zuvlul/raft"
)

// ErrUnknown means the write may or may not have happened: the context ended,
// or the session expired, while an earlier attempt was still unanswered.
var ErrUnknown = errors.New("client: outcome unknown")

// Client issues one operation at a time; concurrent calls wait for each other.
// For parallel load use several clients.
type Client struct {
	// TryTimeout bounds one attempt. Default 2s.
	TryTimeout time.Duration

	endpoints []string
	http      *http.Client

	mu      sync.Mutex
	current string // server to try first
	next    int
	session uint64
	seq     uint64
}

// New makes a client. Endpoints are "host:port" client addresses; one
// reachable server is enough to find the leader.
func New(endpoints ...string) *Client {
	return &Client{TryTimeout: 2 * time.Second, endpoints: endpoints, current: endpoints[0],
		http: &http.Client{
			// A redirect names the leader; we want to remember it.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
			Transport:     &http.Transport{MaxIdleConnsPerHost: 2, IdleConnTimeout: time.Minute},
		}}
}

// Close releases idle connections.
func (c *Client) Close() { c.http.CloseIdleConnections() }

// Get reads a key. The answer is linearizable.
func (c *Client) Get(ctx context.Context, key string) (value []byte, found bool, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	body, err := json.Marshal(api.Command{Op: "get", Key: key})
	if err != nil {
		return nil, false, err
	}
	r, err := c.retry(ctx, http.MethodPost, "/v1/command", body, false)
	if errors.Is(err, ErrUnknown) {
		err = fmt.Errorf("client: no answer: %w", ctx.Err())
	}
	return r.Value, r.Found, err
}

// Put sets a key.
func (c *Client) Put(ctx context.Context, key string, value []byte) error {
	_, err := c.write(ctx, api.Command{Op: "put", Key: key, Value: value})
	return err
}

// Delete removes a key and reports whether it existed.
func (c *Client) Delete(ctx context.Context, key string) (bool, error) {
	r, err := c.write(ctx, api.Command{Op: "delete", Key: key})
	return r.OK, err
}

// CAS sets key to value if it currently holds expect. If not, it returns what
// the key held.
func (c *Client) CAS(ctx context.Context, key string, expect, value []byte) (api.Result, error) {
	return c.write(ctx, api.Command{Op: "cas", Key: key, Value: value, Expect: expect})
}

// Create sets key to value if the key does not exist.
func (c *Client) Create(ctx context.Context, key string, value []byte) (api.Result, error) {
	return c.write(ctx, api.Command{Op: "cas", Key: key, Value: value, ExpectAbsent: true})
}

// AddMember adds a server to the cluster.
func (c *Client) AddMember(ctx context.Context, m raft.Member) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	body, _ := json.Marshal(m)
	_, err := c.retry(ctx, http.MethodPost, "/v1/members", body, false)
	return err
}

// RemoveMember removes a server from the cluster.
func (c *Client) RemoveMember(ctx context.Context, id uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, err := c.retry(ctx, http.MethodDelete, fmt.Sprintf("/v1/members/%d", id), nil, false)
	return err
}

// Cluster returns the state of all members as seen by the first server that
// answers.
func (c *Client) Cluster(ctx context.Context) (api.ClusterView, error) {
	var last error
	for _, ep := range c.endpoints {
		var v api.ClusterView
		if last = c.once(ctx, ep, http.MethodGet, "/v1/cluster", nil, &v); last == nil {
			return v, nil
		}
	}
	return api.ClusterView{}, last
}

func (c *Client) write(ctx context.Context, cmd api.Command) (api.Result, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for {
		if c.session == 0 {
			body, _ := json.Marshal(api.Command{Op: "register"})
			r, err := c.retry(ctx, http.MethodPost, "/v1/command", body, false)
			if errors.Is(err, ErrUnknown) {
				// At worst an unused session was left behind.
				return r, fmt.Errorf("client: no session: %w", ctx.Err())
			}
			if err != nil {
				return r, err
			}
			c.session, c.seq = r.Session, 0
		}
		c.seq++
		cmd.Session, cmd.Seq = c.session, c.seq
		body, err := json.Marshal(cmd)
		if err != nil {
			return api.Result{}, err
		}
		r, err := c.retry(ctx, http.MethodPost, "/v1/command", body, true)
		if errors.Is(err, errExpiredUnused) {
			c.session = 0
			continue
		}
		return r, err
	}
}

// errExpiredUnused: the session was gone before the command was first tried.
var errExpiredUnused = errors.New("client: session expired")

type statusError struct {
	body   api.Error
	leader string
}

func (e *statusError) Error() string { return e.body.Message }

// retry repeats a request until it gets a definite answer or ctx ends.
func (c *Client) retry(ctx context.Context, method, path string, body []byte, session bool) (api.Result, error) {
	pause := 5 * time.Millisecond
	inDoubt := false // an attempt without a definite answer was made
	for {
		var r api.Result
		tryCtx, cancel := context.WithTimeout(ctx, c.TryTimeout)
		err := c.once(tryCtx, c.current, method, path, body, &r)
		cancel()
		if err == nil {
			return r, nil
		}
		var se *statusError
		if errors.As(err, &se) {
			switch se.body.Code {
			case api.CodeExpired:
				if session && !inDoubt {
					return r, errExpiredUnused
				}
				c.session = 0
				return r, fmt.Errorf("%w: session expired during a retry", ErrUnknown)
			case api.CodeNotLeader:
				if se.leader != "" && se.leader != c.current {
					c.current = se.leader
				} else {
					c.rotate()
				}
			case api.CodeRetry:
			case api.CodeUnknown:
				inDoubt = true
				c.rotate()
			default:
				return r, se
			}
		} else {
			inDoubt = true
			c.rotate()
		}
		select {
		case <-ctx.Done():
			if inDoubt {
				return r, fmt.Errorf("%w: %v (last error: %v)", ErrUnknown, ctx.Err(), err)
			}
			return r, fmt.Errorf("client: %w (last error: %v)", ctx.Err(), err)
		case <-time.After(pause):
			pause = min(2*pause, 200*time.Millisecond)
		}
	}
}

func (c *Client) rotate() {
	c.next = (c.next + 1) % len(c.endpoints)
	c.current = c.endpoints[c.next]
}

func (c *Client) once(ctx context.Context, ep, method, path string, body []byte, out any) error {
	req, err := http.NewRequestWithContext(ctx, method, "http://"+ep+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode == http.StatusOK {
		return json.Unmarshal(b, out)
	}
	se := &statusError{}
	if json.Unmarshal(b, &se.body) != nil || se.body.Code == "" {
		return fmt.Errorf("client: unexpected answer %s", resp.Status)
	}
	if u, err := url.Parse(resp.Header.Get("Location")); err == nil {
		se.leader = u.Host
	}
	return se
}
