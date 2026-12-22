package wal

import (
	"io"
	"os"
	"path/filepath"
)

// FS is the small part of a file system the log needs. The simulator supplies
// an implementation that loses unsynced data and tears writes on a crash.
type FS interface {
	List() ([]string, error)
	ReadFile(name string) ([]byte, error)
	// Create makes an empty file, truncating an existing one.
	Create(name string) (File, error)
	// OpenAppend opens an existing file, cut to size bytes, for appending.
	OpenAppend(name string, size int64) (File, error)
	Rename(from, to string) error
	Remove(name string) error
	// SyncDir makes earlier creations, renames and removals durable.
	SyncDir() error
}

// File is an append-only file.
type File interface {
	io.Writer
	Sync() error
	Close() error
}

// DirFS is an FS rooted at a real directory.
type DirFS string

// List returns the names in the directory.
func (d DirFS) List() ([]string, error) {
	es, err := os.ReadDir(string(d))
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(es))
	for _, e := range es {
		names = append(names, e.Name())
	}
	return names, nil
}

func (d DirFS) path(name string) string { return filepath.Join(string(d), name) }

// ReadFile reads a whole file.
func (d DirFS) ReadFile(name string) ([]byte, error) { return os.ReadFile(d.path(name)) }

// Create implements FS.
func (d DirFS) Create(name string) (File, error) {
	return os.OpenFile(d.path(name), os.O_CREATE|os.O_TRUNC|os.O_WRONLY|os.O_APPEND, 0o600)
}

// OpenAppend implements FS.
func (d DirFS) OpenAppend(name string, size int64) (File, error) {
	f, err := os.OpenFile(d.path(name), os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		return nil, err
	}
	if err := f.Truncate(size); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

// Rename implements FS.
func (d DirFS) Rename(from, to string) error { return os.Rename(d.path(from), d.path(to)) }

// Remove implements FS.
func (d DirFS) Remove(name string) error { return os.Remove(d.path(name)) }

// SyncDir implements FS.
func (d DirFS) SyncDir() error {
	f, err := os.Open(string(d))
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}
