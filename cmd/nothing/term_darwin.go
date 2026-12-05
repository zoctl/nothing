package main

import "syscall"

const (
	ioctlGetTermios = syscall.TIOCGETA
	ioctlSetTermios = syscall.TIOCSETA
)

// tcflag is the type of Termios's flags.
type tcflag = uint64
