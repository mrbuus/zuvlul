package server

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"github.com/mrbuus/zuvlul/api"
	"github.com/mrbuus/zuvlul/client"
	"github.com/mrbuus/zuvlul/kv"
	"github.com/mrbuus/zuvlul/raft"
	"github.com/mrbuus/zuvlul/replica"
)

//go:embed page.html
var page []byte

const (
	requestTimeout = 5 * time.Second
	maxBody        = 4 << 20 // two values of 1 MiB in base64, and some room
)

func (s *Server) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Content-Security-Policy",
			"default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; connect-src 'self'; frame-ancestors 'none'")
		w.Write(page)
	})
	mux.HandleFunc("GET /v1/status", s.getStatus)
	mux.HandleFunc("GET /v1/cluster", s.getCluster)
	mux.HandleFunc("GET /v1/kv/{key...}", func(w http.ResponseWriter, r *http.Request) {
		s.read(w, r, r.PathValue("key"))
	})
	mux.HandleFunc("PUT /v1/kv/{key...}", func(w http.ResponseWriter, r *http.Request) {
		value, err := io.ReadAll(http.MaxBytesReader(w, r.Body, kv.MaxValue))
		if err != nil {
			writeError(w, http.StatusBadRequest, api.CodeBadRequest, err.Error())
			return
		}
		s.submit(w, r, kv.Command{Op: kv.OpPut, Key: r.PathValue("key"), Value: value})
	})
	mux.HandleFunc("DELETE /v1/kv/{key...}", func(w http.ResponseWriter, r *http.Request) {
		s.submit(w, r, kv.Command{Op: kv.OpDelete, Key: r.PathValue("key")})
	})
	mux.HandleFunc("POST /v1/command", func(w http.ResponseWriter, r *http.Request) {
		var c api.Command
		if !readJSON(w, r, &c) {
			return
		}
		if c.Op == "get" {
			s.read(w, r, c.Key)
			return
		}
		op, ok := map[string]kv.Op{"register": kv.OpRegister, "put": kv.OpPut, "delete": kv.OpDelete, "cas": kv.OpCAS}[c.Op]
		if !ok {
			writeError(w, http.StatusBadRequest, api.CodeBadRequest, fmt.Sprintf("unknown op %q", c.Op))
			return
		}
		s.submit(w, r, kv.Command{Op: op, Session: c.Session, Seq: c.Seq, Key: c.Key, Value: c.Value,
			Expect: c.Expect, ExpectAbsent: c.ExpectAbsent})
	})
	mux.HandleFunc("POST /v1/members", func(w http.ResponseWriter, r *http.Request) {
		var m raft.Member
		if !readJSON(w, r, &m) {
			return
		}
		if m.ID == 0 || m.PeerAddr == "" || m.ClientAddr == "" {
			writeError(w, http.StatusBadRequest, api.CodeBadRequest, "a member needs id, peer_addr and client_addr")
			return
		}
		s.serve(w, r, func(rep *replica.Replica, id uint64) { rep.AddMember(id, m) })
	})
	mux.HandleFunc("DELETE /v1/members/{id}", func(w http.ResponseWriter, r *http.Request) {
		member, err := strconv.ParseUint(r.PathValue("id"), 10, 64)
		if err != nil {
			writeError(w, http.StatusBadRequest, api.CodeBadRequest, "bad server id")
			return
		}
		s.serve(w, r, func(rep *replica.Replica, id uint64) { rep.RemoveMember(id, member) })
	})
	if s.cfg.Demo {
		mux.HandleFunc("POST /v1/demo/isolate", s.isolate)
		mux.HandleFunc("POST /v1/demo/write", s.demoWrite)
	}
	return s.checkHost(mux)
}

// checkHost refuses requests that reached us under a foreign name. Without
// it a web page could use DNS rebinding to talk to a server on localhost.
// Cross-site writes are already impossible: they need a CORS preflight, which
// we never approve, because the methods or the content type are not "simple".
func (s *Server) checkHost(next http.Handler) http.Handler {
	own, _, _ := net.SplitHostPort(s.cfg.ClientAddr)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host := r.Host
		if h, _, err := net.SplitHostPort(host); err == nil {
			host = h
		}
		if host != "localhost" && host != own && net.ParseIP(host) == nil {
			writeError(w, http.StatusForbidden, api.CodeBadRequest, "unexpected Host header")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) read(w http.ResponseWriter, r *http.Request, key string) {
	if key == "" || len(key) > kv.MaxKey {
		writeError(w, http.StatusBadRequest, api.CodeBadRequest, "bad key length")
		return
	}
	s.serve(w, r, func(rep *replica.Replica, id uint64) { rep.Read(id, key) })
}

func (s *Server) submit(w http.ResponseWriter, r *http.Request, c kv.Command) {
	if err := c.Validate(); err != nil {
		writeError(w, http.StatusBadRequest, api.CodeBadRequest, err.Error())
		return
	}
	s.serve(w, r, func(rep *replica.Replica, id uint64) { rep.Submit(id, c) })
}

// serve runs a request and translates the outcome to HTTP.
func (s *Server) serve(w http.ResponseWriter, r *http.Request, start func(*replica.Replica, uint64)) {
	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()
	var leader raft.Member
	res, err := s.do(ctx, func(rep *replica.Replica, id uint64) {
		// Runs on the main loop, so it may look at the state.
		for _, m := range rep.Node().Members() {
			if m.ID == rep.Node().Leader() && m.ID != s.cfg.ID {
				leader = m
			}
		}
		start(rep, id)
	})
	switch {
	case err == nil && res.Err == kv.ErrNone:
		writeJSON(w, http.StatusOK, api.Result{Session: res.Session, OK: res.OK, Found: res.Found, Value: res.Value})
	case err == nil && res.Err == kv.ErrSessionExpired:
		writeError(w, http.StatusConflict, api.CodeExpired, res.Err.Error())
	case err == nil:
		writeError(w, http.StatusConflict, api.CodeStale, res.Err.Error())
	case errors.Is(err, replica.ErrNotLeader):
		status := http.StatusServiceUnavailable
		if leader.ClientAddr != "" {
			// 307 keeps method and body, so "curl -L" just works.
			w.Header().Set("Location", (&url.URL{Scheme: "http", Host: leader.ClientAddr,
				Path: r.URL.Path, RawPath: r.URL.RawPath}).String())
			status = http.StatusTemporaryRedirect
		}
		writeError(w, status, api.CodeNotLeader, "this server is not the leader")
	case errors.Is(err, raft.ErrBusy), errors.Is(err, raft.ErrNotReady), errors.Is(err, replica.ErrLost):
		writeError(w, http.StatusServiceUnavailable, api.CodeRetry, err.Error())
	case errors.Is(err, raft.ErrBadConfig), errors.Is(err, raft.ErrConfigInFlight):
		writeError(w, http.StatusConflict, api.CodeConflict, err.Error())
	default:
		writeError(w, http.StatusGatewayTimeout, api.CodeUnknown, err.Error())
	}
}

func (s *Server) getStatus(w http.ResponseWriter, _ *http.Request) {
	st, err := s.Status()
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, api.CodeRetry, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, st)
}

var peerClient = &http.Client{Timeout: 400 * time.Millisecond,
	Transport: &http.Transport{MaxIdleConnsPerHost: 4, IdleConnTimeout: time.Minute}}

// getCluster asks every member for its status, so that the page needs to talk
// to one origin only.
func (s *Server) getCluster(w http.ResponseWriter, r *http.Request) {
	self, err := s.Status()
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, api.CodeRetry, err.Error())
		return
	}
	view := api.ClusterView{Self: s.cfg.ID, Nodes: make([]api.NodeView, len(self.Members))}
	var wg sync.WaitGroup
	for i, m := range self.Members {
		view.Nodes[i].ID = m.ID
		if m.ID == self.ID {
			view.Nodes[i].Status = &self
			continue
		}
		wg.Go(func() {
			st := new(api.Status)
			if err := peerJSON(r.Context(), http.MethodGet, m.ClientAddr, "/v1/status", st); err != nil {
				view.Nodes[i].Error = "unreachable"
				return
			}
			view.Nodes[i].Status = st
		})
	}
	wg.Wait()
	writeJSON(w, http.StatusOK, view)
}

func peerJSON(ctx context.Context, method, addr, path string, out any) error {
	req, err := http.NewRequestWithContext(ctx, method, "http://"+addr+path, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := peerClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return errors.New(resp.Status)
	}
	return json.NewDecoder(io.LimitReader(resp.Body, maxBody)).Decode(out)
}

// isolate cuts a server off from its peers or reconnects it. A request about
// another member is passed on to it.
func (s *Server) isolate(w http.ResponseWriter, r *http.Request) {
	if !isJSON(w, r) {
		return
	}
	id, err1 := strconv.ParseUint(r.URL.Query().Get("id"), 10, 64)
	on, err2 := strconv.ParseBool(r.URL.Query().Get("on"))
	if err := errors.Join(err1, err2); err != nil {
		writeError(w, http.StatusBadRequest, api.CodeBadRequest, "need id=<server> and on=<true|false>")
		return
	}
	if id == s.cfg.ID {
		s.trans.cut.Store(on)
		writeJSON(w, http.StatusOK, api.Result{OK: true})
		return
	}
	st, err := s.Status()
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, api.CodeRetry, err.Error())
		return
	}
	for _, m := range st.Members {
		if m.ID != id {
			continue
		}
		var res api.Result
		if err := peerJSON(r.Context(), http.MethodPost, m.ClientAddr,
			fmt.Sprintf("/v1/demo/isolate?id=%d&on=%t", id, on), &res); err != nil {
			writeError(w, http.StatusBadGateway, api.CodeUnknown, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, res)
		return
	}
	writeError(w, http.StatusNotFound, api.CodeBadRequest, "no such member")
}

// demoWrite performs one ordinary client write on behalf of the page, which
// may only talk to this server and so cannot follow a redirect to the leader.
func (s *Server) demoWrite(w http.ResponseWriter, r *http.Request) {
	if !isJSON(w, r) {
		return
	}
	st, err := s.Status()
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, api.CodeRetry, err.Error())
		return
	}
	var addrs []string
	for _, m := range st.Members {
		addrs = append(addrs, m.ClientAddr)
	}
	if len(addrs) == 0 {
		writeError(w, http.StatusServiceUnavailable, api.CodeRetry, "this server has not joined a cluster yet")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	c := client.New(addrs...)
	defer c.Close()
	c.TryTimeout = 500 * time.Millisecond
	now := time.Now()
	if err := c.Put(ctx, fmt.Sprintf("demo/%02d", now.Second()), []byte(now.Format(time.RFC3339Nano))); err != nil {
		writeError(w, http.StatusGatewayTimeout, api.CodeUnknown, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, api.Result{OK: true})
}

func isJSON(w http.ResponseWriter, r *http.Request) bool {
	if t, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type")); t != "application/json" {
		writeError(w, http.StatusUnsupportedMediaType, api.CodeBadRequest, "Content-Type must be application/json")
		return false
	}
	return true
}

func readJSON(w http.ResponseWriter, r *http.Request, v any) bool {
	if !isJSON(w, r) {
		return false
	}
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody))
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		writeError(w, http.StatusBadRequest, api.CodeBadRequest, err.Error())
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v) // an error means the client is gone
}

func writeError(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, api.Error{Code: code, Message: msg})
}
