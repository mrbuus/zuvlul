package wal

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/mrbuus/zuvlul/raft"
)

func entry(i, term uint64, s string) raft.Entry {
	return raft.Entry{Index: i, Term: term, Data: []byte(s)}
}

func mustOpen(t *testing.T, dir string) (*Store, State) {
	t.Helper()
	s, st, found, err := Open(DirFS(dir))
	if err != nil || !found {
		t.Fatalf("open: found %t, %v", found, err)
	}
	t.Cleanup(func() { s.Close() })
	return s, st
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

var founding = raft.Snapshot{Members: []raft.Member{{ID: 1, PeerAddr: "p", ClientAddr: "c"}}}

// build writes a small log and returns the file and the state after each frame.
func build(t *testing.T, dir string) (file string, states []State) {
	s, _, found, err := Open(DirFS(dir))
	if err != nil || found {
		t.Fatalf("fresh directory: found %t, %v", found, err)
	}
	must(t, s.Checkpoint(raft.HardState{}, founding, nil))
	must(t, s.Append(&raft.HardState{Term: 1, Vote: 1}, nil))
	must(t, s.Append(nil, []raft.Entry{entry(1, 1, "a"), entry(2, 1, "b"), entry(3, 1, "c")}))
	must(t, s.Append(&raft.HardState{Term: 2}, []raft.Entry{entry(2, 2, "B")})) // replaces 2 and 3
	must(t, s.Append(nil, []raft.Entry{entry(3, 2, "C")}))
	must(t, s.Close())
	abc := []raft.Entry{entry(1, 1, "a"), entry(2, 1, "b"), entry(3, 1, "c")}
	aB := []raft.Entry{entry(1, 1, "a"), entry(2, 2, "B")}
	return filepath.Join(dir, "log-0000000000000001"), []State{
		{Snapshot: founding},
		{Snapshot: founding, HardState: raft.HardState{Term: 1, Vote: 1}},
		{Snapshot: founding, HardState: raft.HardState{Term: 1, Vote: 1}, Entries: abc},
		{Snapshot: founding, HardState: raft.HardState{Term: 2}, Entries: aB},
		{Snapshot: founding, HardState: raft.HardState{Term: 2}, Entries: append(aB[:2:2], entry(3, 2, "C"))},
	}
}

func same(a, b State) bool {
	a.TornBytes, b.TornBytes = 0, 0
	if len(a.Entries) == 0 && len(b.Entries) == 0 {
		a.Entries, b.Entries = nil, nil
	}
	return reflect.DeepEqual(a, b)
}

// TestTornAtEveryByte cuts the file at every length and also fills the rest
// with zeros, as a file system may after a power failure. Recovery must return
// exactly the frames that are complete, and appending must work afterwards.
func TestTornAtEveryByte(t *testing.T) {
	file, states := build(t, t.TempDir())
	full, err := os.ReadFile(file)
	must(t, err)
	offs := append(Frames(full), len(full))
	if len(offs) != len(states)+1 {
		t.Fatalf("%d frames, want %d", len(offs)-1, len(states))
	}
	for cut := offs[1]; cut <= len(full); cut++ {
		for _, zeros := range []bool{false, true} {
			data := bytes.Clone(full[:cut])
			if zeros {
				data = append(data, make([]byte, len(full)-cut)...)
			}
			frames := 0
			for frames+1 < len(offs) && offs[frames+1] <= cut {
				frames++
			}
			// Zero fill can complete a frame whose missing bytes are zeros.
			if zeros && len(Frames(data)) != frames {
				frames = len(Frames(data))
			}
			dir := t.TempDir()
			must(t, os.WriteFile(filepath.Join(dir, filepath.Base(file)), data, 0o600))
			s, st := mustOpen(t, dir)
			if !same(st, states[frames-1]) {
				t.Fatalf("cut %d, zeros %t: recovered %+v, want %+v", cut, zeros, st, states[frames-1])
			}
			if st.TornBytes != len(data)-offs[frames] {
				t.Errorf("cut %d: %d torn bytes", cut, st.TornBytes)
			}
			must(t, s.Append(&raft.HardState{Term: 9}, nil))
			s.Close()
			if _, st := mustOpen(t, dir); st.HardState.Term != 9 {
				t.Fatalf("cut %d: append after recovery was lost", cut)
			}
		}
	}
}

// TestBitRotIsRefused flips every byte before the last frame. That data was
// acknowledged, so silently dropping it would break safety.
func TestBitRotIsRefused(t *testing.T) {
	file, _ := build(t, t.TempDir())
	full, err := os.ReadFile(file)
	must(t, err)
	offs := Frames(full)
	for i := range offs[len(offs)-1] {
		data := bytes.Clone(full)
		data[i] ^= 0x40
		dir := t.TempDir()
		must(t, os.WriteFile(filepath.Join(dir, filepath.Base(file)), data, 0o600))
		if _, _, _, err := Open(DirFS(dir)); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("byte %d damaged: %v", i, err)
		}
	}
}

func TestCheckpoint(t *testing.T) {
	dir := t.TempDir()
	build(t, dir)
	s, _ := mustOpen(t, dir)
	snap := raft.Snapshot{Index: 2, Term: 2, Members: founding.Members, Data: []byte("state")}
	must(t, s.Checkpoint(raft.HardState{Term: 3, Vote: 1}, snap, []raft.Entry{entry(3, 2, "C")}))
	must(t, s.Append(nil, []raft.Entry{entry(4, 3, "d")}))
	s.Close()
	// Leftovers of an interrupted checkpoint and of a deletion that was lost.
	must(t, os.WriteFile(filepath.Join(dir, tmpName), []byte("half"), 0o600))
	must(t, os.WriteFile(filepath.Join(dir, "log-0000000000000001"), []byte("old"), 0o600))
	_, st := mustOpen(t, dir)
	want := State{HardState: raft.HardState{Term: 3, Vote: 1}, Snapshot: snap,
		Entries: []raft.Entry{entry(3, 2, "C"), entry(4, 3, "d")}}
	if !same(st, want) {
		t.Errorf("got %+v", st)
	}
	names, _ := DirFS(dir).List()
	if len(names) != 1 {
		t.Errorf("leftovers not removed: %v", names)
	}
}

type badSync struct{ DirFS }
type badFile struct{ File }

func (b badSync) OpenAppend(n string, size int64) (File, error) {
	f, err := b.DirFS.OpenAppend(n, size)
	return &badFile{f}, err
}

var errDisk = errors.New("disk failure")

func (b *badFile) Sync() error {
	if b.File == nil {
		return errDisk
	}
	b.File = nil // only the first sync (in Open) works
	return nil
}
func (b *badFile) Write(p []byte) (int, error) { return len(p), nil }
func (b *badFile) Close() error                { return nil }

func TestFailedSyncIsFinal(t *testing.T) {
	dir := t.TempDir()
	build(t, dir)
	s, _, _, err := Open(badSync{DirFS(dir)})
	must(t, err)
	if err := s.Append(&raft.HardState{Term: 5}, nil); !errors.Is(err, errDisk) {
		t.Fatalf("got %v", err)
	}
	if err := s.Checkpoint(raft.HardState{}, founding, nil); !errors.Is(err, errDisk) {
		t.Errorf("store kept working after a failed fsync: %v", err)
	}
}

func FuzzOpen(f *testing.F) {
	f.Add([]byte("ZUVL"))
	f.Fuzz(func(t *testing.T, b []byte) {
		dir := t.TempDir()
		must(t, os.WriteFile(filepath.Join(dir, "log-0000000000000001"), b, 0o600))
		if s, _, _, err := Open(DirFS(dir)); err == nil {
			s.Close()
		}
	})
}
