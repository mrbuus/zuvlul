// Package api defines the JSON messages of the client protocol.
package api

import "github.com/mrbuus/zuvlul/raft"

// Command is the body of POST /v1/command. Byte fields are base64 in JSON.
type Command struct {
	Op           string `json:"op"` // get, register, put, delete, cas
	Key          string `json:"key,omitempty"`
	Value        []byte `json:"value,omitempty"`
	Expect       []byte `json:"expect,omitempty"`
	ExpectAbsent bool   `json:"expect_absent,omitempty"`
	Session      uint64 `json:"session,omitempty"`
	Seq          uint64 `json:"seq,omitempty"`
}

// Result is the answer to a command or a read.
type Result struct {
	Session uint64 `json:"session,omitempty"`
	OK      bool   `json:"ok"`
	Found   bool   `json:"found"`
	Value   []byte `json:"value,omitempty"`
}

// Error codes. All but CodeUnknown mean the request had no effect.
const (
	CodeBadRequest = "bad_request"
	CodeNotLeader  = "not_leader" // try another server
	CodeRetry      = "retry"      // try again shortly
	CodeExpired    = "session_expired"
	CodeStale      = "stale_seq"
	CodeConflict   = "conflict"
	CodeUnknown    = "unknown_outcome" // it may or may not have happened
)

// Error is the body of every non-2xx answer.
type Error struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// LogEntry summarises one entry for display.
type LogEntry struct {
	Index uint64 `json:"index"`
	Term  uint64 `json:"term"`
	Text  string `json:"text"`
}

// Event is a role change seen by one server.
type Event struct {
	TimeMS int64  `json:"time_ms"`
	Term   uint64 `json:"term"`
	Role   string `json:"role"`
	Leader uint64 `json:"leader"`
}

// Status describes one server.
type Status struct {
	ID        uint64            `json:"id"`
	Cluster   string            `json:"cluster"`
	Role      string            `json:"role"`
	Term      uint64            `json:"term"`
	Vote      uint64            `json:"vote"`
	Leader    uint64            `json:"leader"`
	First     uint64            `json:"first"`
	Last      uint64            `json:"last"`
	Commit    uint64            `json:"commit"`
	Applied   uint64            `json:"applied"`
	Snapshot  uint64            `json:"snapshot"`
	LogBytes  int64             `json:"log_bytes"`
	Keys      int               `json:"keys"`
	Elapsed   int               `json:"elapsed_ticks"`
	Timeout   int               `json:"timeout_ticks"`
	TickMS    int64             `json:"tick_ms"`
	Demo      bool              `json:"demo"`
	Isolated  bool              `json:"isolated"`
	Members   []raft.Member     `json:"members"`
	Peers     []raft.PeerStatus `json:"peers"`
	Entries   []LogEntry        `json:"entries"`
	Events    []Event           `json:"events"`
	LostSends uint64            `json:"lost_sends"`
}

// NodeView is one server as seen from another one.
type NodeView struct {
	ID     uint64  `json:"id"`
	Error  string  `json:"error,omitempty"`
	Status *Status `json:"status,omitempty"`
}

// ClusterView is the answer to GET /v1/cluster.
type ClusterView struct {
	Self  uint64     `json:"self"`
	Nodes []NodeView `json:"nodes"`
}
