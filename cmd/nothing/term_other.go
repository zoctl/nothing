//go:build !linux && !darwin

package main

import (
	"errors"
	"os"
)

func isTerminal(int) bool         { return false }
func termSize(int) (int, int)     { return 0, 0 }
func keyMode(int) (func(), error) { return nil, errors.New("no terminal support here") }
func rawMode(int) (func(), error) { return nil, errors.New("no terminal support here") }
func onResize(chan<- os.Signal)   {}
