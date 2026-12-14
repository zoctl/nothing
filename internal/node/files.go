package node

import (
	"errors"
	"io/fs"
	"os"
)

// The instance directory is the run's to write, and the agent is often
// root. What the agent writes there itself goes into a file it has just
// made, never through a link the run left in its place.

// writeFresh writes data to a new file at path, in place of whatever was
// there.
func writeFresh(path string, data []byte, mode os.FileMode) error {
	f, err := createFresh(path, mode)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

// createFresh makes a new file at path, in place of whatever was there.
// A link at path is removed, and O_EXCL refuses one put back since.
func createFresh(path string, mode os.FileMode) (*os.File, error) {
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	return os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
}

// ownDir makes the directory path, in place of a link or a file there.
func ownDir(path string, mode os.FileMode) error {
	if fi, err := os.Lstat(path); err == nil && !fi.IsDir() {
		if err := os.Remove(path); err != nil {
			return err
		}
	}
	return os.MkdirAll(path, mode)
}

// openFile opens path for reading when it's a regular file, and not a
// link to one.
func openFile(path string) (*os.File, error) {
	before, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !before.Mode().IsRegular() {
		return nil, errors.New("not a regular file")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	// The one looked at, not one swapped in since.
	if st, err := f.Stat(); err != nil || !os.SameFile(before, st) {
		f.Close()
		return nil, errors.New("not a regular file")
	}
	return f, nil
}
