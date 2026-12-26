package main

import (
	"os"

	"github.com/zoctl/nothing/internal/privatefs"
)

func privateDirInfo(path, purpose string) (os.FileInfo, error) {
	return privatefs.DirInfo(path, purpose)
}

func lockPrivateDir(path, purpose string) (*os.File, error) {
	return privatefs.LockDir(path, purpose)
}
