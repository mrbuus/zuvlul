package server

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/mrbuus/zuvlul/wal"
)

// openDir prepares and locks a data directory. The identity file stops a
// server from starting on the disk of another one, which would let one set of
// votes be used by two servers.
func openDir(dir, cluster string, id uint64) (wal.FS, *os.File, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, nil, err
	}
	lock, err := os.OpenFile(filepath.Join(dir, "lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, nil, err
	}
	if err := lockFile(lock); err != nil {
		lock.Close()
		return nil, nil, fmt.Errorf("data directory %s is in use by another process: %w", dir, err)
	}
	fail := func(err error) (wal.FS, *os.File, error) {
		lock.Close()
		return nil, nil, err
	}
	want := fmt.Sprintf("cluster %q server %d\n", cluster, id)
	path := filepath.Join(dir, "identity")
	have, err := os.ReadFile(path)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		if err := writeSynced(path, want); err != nil {
			return fail(err)
		}
		for _, d := range []string{dir, filepath.Dir(filepath.Clean(dir))} {
			if err := wal.DirFS(d).SyncDir(); err != nil {
				return fail(err)
			}
		}
	case err != nil:
		return fail(err)
	case string(have) != want:
		return fail(fmt.Errorf("data directory %s belongs to %swant %s", dir, have, want))
	}
	return wal.DirFS(dir), lock, nil
}

func writeSynced(path, s string) error {
	tmp := path + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	_, err = f.WriteString(s)
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
