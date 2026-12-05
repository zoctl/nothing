package main

import "syscall"

const (
	ioctlGetTermios = syscall.TCGETS
	ioctlSetTermios = syscall.TCSETS
)

// tcflag is the type of Termios's flags.
type tcflag = uint32
