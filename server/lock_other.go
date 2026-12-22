//go:build !unix || solaris || aix

package server

import "os"

// lockFile is not implemented here; do not start two servers on one directory.
func lockFile(*os.File) error { return nil }
