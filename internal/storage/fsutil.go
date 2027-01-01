package storage

import (
	"errors"
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

// takes an exclusive lock on path, which is held until the returned file is closed.
// returns ErrAlreadyOpen if something else holds it
func lockFile(path string) (*os.File, error) {
	fp, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0644)
	if err != nil {
		return nil, err
	}
	err = unix.Flock(int(fp.Fd()), unix.LOCK_EX|unix.LOCK_NB)
	if err != nil {
		fp.Close()
		if errors.Is(err, unix.EWOULDBLOCK) {
			return nil, fmt.Errorf("%w: %s is locked", ErrAlreadyOpen, path)
		}
		return nil, fmt.Errorf("locking %s: %w", path, err)
	}
	return fp, nil
}

func writeAndSync(path string, data []byte) error {
	fp, err := os.Create(path)
	if err != nil {
		return err
	}
	defer fp.Close()

	if _, err := fp.Write(data); err != nil {
		return err
	}
	if err := fp.Sync(); err != nil {
		return err
	}
	return fp.Close()
}

// fsyncs an existing file or directory
func syncPath(path string) error {
	fd, err := os.Open(path)
	if err != nil {
		return err
	}
	defer fd.Close()
	return fd.Sync()
}
