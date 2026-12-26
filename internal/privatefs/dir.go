// Package privatefs checks and locks private directories shared by CLI and agent jobs.
package privatefs

import (
	"fmt"
	"os"
	"syscall"
)

func DirInfo(path, purpose string) (os.FileInfo, error) {
	info, err := os.Lstat(path)
	if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return nil, fmt.Errorf("%s needs an existing private directory", purpose)
	}
	return info, nil
}

// Callers keep the directory open through publication and retention.
func LockDir(path, purpose string) (*os.File, error) {
	info, err := DirInfo(path, purpose)
	if err != nil {
		return nil, err
	}
	d, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	st, err := d.Stat()
	if err != nil || !os.SameFile(info, st) || syscall.Flock(int(d.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) != nil {
		d.Close()
		return nil, fmt.Errorf("cannot exclusively lock %s directory", purpose)
	}
	return d, nil
}
