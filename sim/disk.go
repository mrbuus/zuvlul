package sim

import (
	"errors"
	"fmt"
	"math/rand/v2"

	"github.com/mrbuus/zuvlul/wal"
)

var errCrashed = errors.New("sim: machine crashed")

// inode is a file's contents: what a reader sees now, and what the platter is
// guaranteed to hold.
type inode struct {
	data   []byte
	synced []byte
}

// Disk is an in-memory wal.FS with the crash behaviour POSIX permits: data
// not covered by Sync may survive in part or garbled, and directory changes
// not covered by SyncDir may be lost, though they reach the disk in order.
type Disk struct {
	files   map[string]*inode // as seen by the running process
	durable map[string]*inode
	journal []func(map[string]*inode) // directory changes since SyncDir

	// lieAboutSync makes Sync a no-op on files that were synced once before,
	// the bug of forgetting to fsync the log.
	lieAboutSync bool
	budget       int // operations until a crash; negative means no crash
	crashed      bool
	rng          *rand.Rand
}

func newDisk(rng *rand.Rand) *Disk {
	return &Disk{files: map[string]*inode{}, durable: map[string]*inode{}, budget: -1, rng: rng}
}

// op accounts for one operation and reports whether the machine dies in it.
func (d *Disk) op() bool {
	if d.budget == 0 {
		d.crashed = true
	}
	if d.budget > 0 {
		d.budget--
	}
	return d.crashed
}

// crash settles what survives and makes the disk usable again. It reports
// whether some unsynced bytes were lost.
func (d *Disk) crash() (lost bool) {
	for range d.rng.IntN(len(d.journal) + 1) {
		d.journal[0](d.durable)
		d.journal = d.journal[1:]
	}
	lost = len(d.journal) > 0
	d.journal, d.files = nil, map[string]*inode{}
	for _, name := range sortedKeys(d.durable) {
		f := d.durable[name]
		if len(f.data) > len(f.synced) {
			tail := f.data[len(f.synced):]
			keep := d.rng.IntN(len(tail) + 1)
			tail = append([]byte(nil), tail[:keep]...)
			lost = lost || keep < len(f.data)-len(f.synced)
			if keep > 0 && !d.lieAboutSync && d.rng.IntN(3) == 0 {
				// A later page made it to the platter, an earlier one did not.
				at := d.rng.IntN(keep)
				clear(tail[at : at+1+d.rng.IntN(keep-at)])
				lost = true
			}
			f.data = append(append([]byte(nil), f.synced...), tail...)
		} else if len(f.data) < len(f.synced) && d.rng.IntN(2) == 0 {
			f.data = f.synced // the truncation was not durable
		}
		f.synced = f.data
		d.files[name] = f
	}
	d.crashed, d.budget = false, -1
	return lost
}

func (d *Disk) change(f func(map[string]*inode)) {
	f(d.files)
	d.journal = append(d.journal, f)
}

// List implements wal.FS.
func (d *Disk) List() ([]string, error) { return sortedKeys(d.files), nil }

// ReadFile implements wal.FS.
func (d *Disk) ReadFile(name string) ([]byte, error) {
	f := d.files[name]
	if f == nil {
		return nil, fmt.Errorf("sim: no file %s", name)
	}
	return append([]byte(nil), f.data...), nil
}

// Create implements wal.FS.
func (d *Disk) Create(name string) (wal.File, error) {
	if d.op() {
		return nil, errCrashed
	}
	f := &inode{}
	d.change(func(m map[string]*inode) { m[name] = f })
	return &handle{d, f}, nil
}

// OpenAppend implements wal.FS.
func (d *Disk) OpenAppend(name string, size int64) (wal.File, error) {
	if d.op() {
		return nil, errCrashed
	}
	f := d.files[name]
	f.data = f.data[:size:size]
	if d.lieAboutSync {
		f.synced = f.data
	}
	return &handle{d, f}, nil
}

// Rename implements wal.FS.
func (d *Disk) Rename(from, to string) error {
	if d.op() {
		return errCrashed
	}
	d.change(func(m map[string]*inode) { m[to] = m[from]; delete(m, from) })
	return nil
}

// Remove implements wal.FS.
func (d *Disk) Remove(name string) error {
	if d.op() {
		return errCrashed
	}
	d.change(func(m map[string]*inode) { delete(m, name) })
	return nil
}

// SyncDir implements wal.FS.
func (d *Disk) SyncDir() error {
	if d.op() {
		return errCrashed
	}
	for _, f := range d.journal {
		f(d.durable)
	}
	d.journal = nil
	return nil
}

type handle struct {
	d *Disk
	f *inode
}

func (h *handle) Write(p []byte) (int, error) {
	if h.d.op() {
		// Dying inside the write: part of it may have reached the cache.
		if len(p) > 0 && h.d.budget == 0 {
			h.f.data = append(h.f.data, p[:h.d.rng.IntN(len(p)+1)]...)
		}
		return 0, errCrashed
	}
	h.f.data = append(h.f.data, p...)
	return len(p), nil
}

func (h *handle) Sync() error {
	if h.d.op() {
		return errCrashed
	}
	if !h.d.lieAboutSync || h.f.synced == nil {
		h.f.synced = h.f.data[:len(h.f.data):len(h.f.data)]
	}
	return nil
}

func (h *handle) Close() error { return nil }
