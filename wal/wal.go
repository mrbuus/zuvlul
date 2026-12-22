// Package wal stores Raft state durably.
//
// The store is a single file "log-<epoch>". Its first frame is a checkpoint
// (snapshot, hard state and the log tail after the snapshot); each later frame
// is one batch of new state. Taking a checkpoint writes a new file under a
// temporary name, syncs it, and renames it into place, so at every instant
// there is one complete newest file.
//
// Frame layout, little endian:
//
//	magic u32 | sequence u64 | length u32 | CRC-32C u32 | payload
//
// The checksum covers sequence, length and payload. A frame is written and
// synced before the next one is started, so only the last frame can be torn by
// a crash. Recovery relies on that: a bad frame at the end is cut off, but a
// bad frame followed by a good one means the medium lost acknowledged data,
// and Open refuses to continue.
package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/mrbuus/zuvlul/raft"
)

const (
	magic      = 0x4c56555a // "ZUVL"
	headerSize = 20
	tmpName    = "checkpoint.tmp"
	prefix     = "log-"
)

const (
	recCheckpoint = 1
	recHardState  = 2
	recEntry      = 3
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// ErrCorrupt means acknowledged data is damaged. It needs an operator: the
// safe reaction is to remove the server from the cluster and add a fresh one.
var ErrCorrupt = errors.New("wal: log is corrupt")

// State is everything recovered from disk.
type State struct {
	HardState raft.HardState
	Snapshot  raft.Snapshot
	Entries   []raft.Entry
	// TornBytes is how much of an unfinished final write was cut off.
	TornBytes int
}

// Store appends batches to the current file. After any error it is broken for
// good: when fsync fails the kernel may already have dropped the dirty pages,
// so retrying could report success for data that is gone.
type Store struct {
	fs    FS
	f     File
	epoch uint64
	seq   uint64
	size  int64
	err   error
	buf   []byte
}

// Open recovers the store in fs. If it is empty, found is false and the caller
// must call Checkpoint before anything else.
func Open(fs FS) (s *Store, st State, found bool, err error) {
	names, err := fs.List()
	if err != nil {
		return nil, st, false, err
	}
	s = &Store{fs: fs}
	var old []string
	newest := ""
	for _, name := range names {
		if name == tmpName {
			old = append(old, name)
			continue
		}
		num, ok := strings.CutPrefix(name, prefix)
		if !ok {
			continue
		}
		epoch, err := strconv.ParseUint(num, 16, 64)
		if err != nil {
			continue
		}
		if newest == "" || epoch > s.epoch {
			if newest != "" {
				old = append(old, newest)
			}
			newest, s.epoch = name, epoch
		} else {
			old = append(old, name)
		}
	}
	if newest == "" {
		return s, st, false, nil
	}
	data, err := fs.ReadFile(newest)
	if err != nil {
		return nil, st, false, err
	}
	good, err := s.replay(data, &st)
	if err != nil {
		return nil, st, false, fmt.Errorf("%s: %w", newest, err)
	}
	st.TornBytes = len(data) - good
	if s.f, err = fs.OpenAppend(newest, int64(good)); err != nil {
		return nil, st, false, err
	}
	s.size = int64(good)
	// Data read back may still be only in the page cache if the process, not
	// the machine, crashed between write and fsync. Sync before relying on it.
	if err := s.f.Sync(); err != nil {
		return nil, st, false, err
	}
	for _, name := range old {
		if err := fs.Remove(name); err != nil {
			return nil, st, false, err
		}
	}
	if err := fs.SyncDir(); err != nil {
		return nil, st, false, err
	}
	return s, st, true, nil
}

// readFrame decodes the frame at the start of b.
func readFrame(b []byte) (seq uint64, payload []byte, ok bool) {
	if len(b) < headerSize || binary.LittleEndian.Uint32(b) != magic {
		return 0, nil, false
	}
	seq = binary.LittleEndian.Uint64(b[4:])
	n := uint64(binary.LittleEndian.Uint32(b[12:]))
	if n > uint64(len(b)-headerSize) {
		return 0, nil, false
	}
	payload = b[headerSize : headerSize+n]
	crc := crc32.Checksum(b[4:16], castagnoli)
	crc = crc32.Update(crc, castagnoli, payload)
	return seq, payload, crc == binary.LittleEndian.Uint32(b[16:])
}

// replay applies all good frames and returns the length of the good prefix.
func (s *Store) replay(data []byte, st *State) (int, error) {
	off := 0
	for off < len(data) {
		seq, payload, ok := readFrame(data[off:])
		if !ok || seq != s.seq+1 {
			if off == 0 {
				// The first frame was synced before the file got its name.
				return 0, fmt.Errorf("%w: damaged checkpoint", ErrCorrupt)
			}
			for i := off + 1; i+headerSize <= len(data); i++ {
				if later, _, ok := readFrame(data[i:]); ok && later > s.seq {
					return 0, fmt.Errorf("%w: bad frame at byte %d, but frame %d at byte %d is intact",
						ErrCorrupt, off, later, i)
				}
			}
			return off, nil
		}
		if err := applyFrame(payload, st, off == 0); err != nil {
			return 0, fmt.Errorf("%w: frame %d: %v", ErrCorrupt, seq, err)
		}
		s.seq = seq
		off += headerSize + len(payload)
	}
	if off == 0 {
		return 0, fmt.Errorf("%w: empty file", ErrCorrupt)
	}
	return off, nil
}

func applyFrame(payload []byte, st *State, first bool) error {
	d := raft.NewDecoder(payload)
	for d.More() {
		kind := d.Byte()
		if (kind == recCheckpoint) != first {
			return errors.New("checkpoint record out of place")
		}
		first = false
		switch kind {
		case recCheckpoint:
			st.Snapshot = d.Snapshot()
		case recHardState:
			st.HardState = raft.HardState{Term: d.Uint(), Vote: d.Uint()}
		case recEntry:
			e := d.Entry()
			base := st.Snapshot.Index
			if d.Err() != nil && !d.More() {
				return d.Err()
			}
			if e.Index <= base || e.Index > base+uint64(len(st.Entries))+1 {
				return fmt.Errorf("entry %d does not follow the log", e.Index)
			}
			// A later entry at the same index overrides the old suffix.
			st.Entries = append(st.Entries[:e.Index-base-1], e)
		default:
			return fmt.Errorf("unknown record type %d", kind)
		}
	}
	return d.Err()
}

func beginFrame(b []byte) []byte { return append(b[:0], make([]byte, headerSize)...) }

func appendState(b []byte, hs *raft.HardState, es []raft.Entry) []byte {
	if hs != nil {
		b = append(b, recHardState)
		b = binary.AppendUvarint(b, hs.Term)
		b = binary.AppendUvarint(b, hs.Vote)
	}
	for _, e := range es {
		b = raft.AppendEntry(append(b, recEntry), e)
	}
	return b
}

// writeFrame seals b, writes it with a single Write and syncs.
func writeFrame(f File, seq uint64, b []byte) error {
	n := len(b) - headerSize
	if n > math.MaxUint32 {
		return errors.New("wal: frame too large")
	}
	binary.LittleEndian.PutUint32(b, magic)
	binary.LittleEndian.PutUint64(b[4:], seq)
	binary.LittleEndian.PutUint32(b[12:], uint32(n))
	crc := crc32.Checksum(b[4:16], castagnoli)
	binary.LittleEndian.PutUint32(b[16:], crc32.Update(crc, castagnoli, b[headerSize:]))
	if _, err := f.Write(b); err != nil {
		return err
	}
	return f.Sync()
}

// Append durably records a new hard state and/or log entries. An entry whose
// index already exists replaces it and everything after it.
func (s *Store) Append(hs *raft.HardState, es []raft.Entry) error {
	if s.err != nil {
		return s.err
	}
	if hs == nil && len(es) == 0 {
		return nil
	}
	if s.f == nil {
		return errors.New("wal: Append before the first Checkpoint")
	}
	s.buf = appendState(beginFrame(s.buf), hs, es)
	if err := writeFrame(s.f, s.seq+1, s.buf); err != nil {
		return s.fail(err)
	}
	s.seq++
	s.size += int64(len(s.buf))
	if cap(s.buf) > 4<<20 {
		s.buf = nil
	}
	return nil
}

// Checkpoint atomically replaces the whole store.
func (s *Store) Checkpoint(hs raft.HardState, snap raft.Snapshot, tail []raft.Entry) error {
	if s.err != nil {
		return s.err
	}
	b := append(beginFrame(nil), recCheckpoint)
	b = raft.AppendSnapshot(b, snap)
	b = appendState(b, &hs, tail)
	f, err := s.fs.Create(tmpName)
	if err != nil {
		return s.fail(err)
	}
	name := func(epoch uint64) string { return fmt.Sprintf("%s%016x", prefix, epoch) }
	if err = writeFrame(f, 1, b); err == nil {
		if err = s.fs.Rename(tmpName, name(s.epoch+1)); err == nil {
			err = s.fs.SyncDir()
		}
	}
	if err != nil {
		f.Close()
		return s.fail(err)
	}
	old := s.f
	s.f, s.seq, s.size = f, 1, int64(len(b))
	s.epoch++
	if old != nil {
		old.Close()
		// Leftovers are harmless and removed by the next Open.
		if err := s.fs.Remove(name(s.epoch - 1)); err != nil {
			return s.fail(err)
		}
	}
	return nil
}

func (s *Store) fail(err error) error {
	s.err = fmt.Errorf("wal: store is unusable: %w", err)
	return s.err
}

// Size is the length of the current file in bytes.
func (s *Store) Size() int64 { return s.size }

// Close releases the file.
func (s *Store) Close() error {
	if s.f == nil {
		return nil
	}
	s.err = errors.Join(s.err, errors.New("wal: closed"))
	return s.f.Close()
}

// Frames returns the byte offsets where the frames of a log file start, for
// tests and diagnostics.
func Frames(data []byte) []int {
	var offs []int
	for off := 0; off < len(data); {
		_, p, ok := readFrame(data[off:])
		if !ok {
			break
		}
		offs = append(offs, off)
		off += headerSize + len(p)
	}
	return slices.Clip(offs)
}
