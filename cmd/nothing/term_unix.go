//go:build linux || darwin

package main

import (
	"os"
	"os/signal"
	"syscall"
	"unsafe"
)

func ioctl(fd int, req uintptr, arg unsafe.Pointer) error {
	if _, _, e := syscall.Syscall(syscall.SYS_IOCTL, uintptr(fd), req, uintptr(arg)); e != 0 {
		return e
	}
	return nil
}

// isTerminal says whether fd is a terminal (not /dev/null, which is a
// character device too).
func isTerminal(fd int) bool {
	var t syscall.Termios
	return ioctl(fd, ioctlGetTermios, unsafe.Pointer(&t)) == nil
}

// termSize is the terminal's columns and rows; 0, 0 when unknown.
func termSize(fd int) (int, int) {
	var ws struct{ Row, Col, X, Y uint16 }
	if ioctl(fd, syscall.TIOCGWINSZ, unsafe.Pointer(&ws)) != nil {
		return 0, 0
	}
	return int(ws.Col), int(ws.Row)
}

// keyMode turns off line buffering and echo, so single keys arrive as
// they're pressed; Ctrl-C still interrupts. restore puts it back.
func keyMode(fd int) (restore func(), err error) {
	return setMode(fd, syscall.ICANON|syscall.ECHO, 0)
}

// rawMode is keyMode that also passes Ctrl-C, Ctrl-Z, Ctrl-S, Ctrl-Q
// and Ctrl-V through as keys.
func rawMode(fd int) (restore func(), err error) {
	return setMode(fd, syscall.ICANON|syscall.ECHO|syscall.ISIG|syscall.IEXTEN, syscall.IXON)
}

func setMode(fd int, lflags, iflags uint64) (restore func(), err error) {
	var old syscall.Termios
	if err := ioctl(fd, ioctlGetTermios, unsafe.Pointer(&old)); err != nil {
		return nil, err
	}
	t := old
	t.Lflag &^= tcflag(lflags)
	t.Iflag &^= tcflag(iflags)
	t.Cc[syscall.VMIN], t.Cc[syscall.VTIME] = 1, 0
	if err := ioctl(fd, ioctlSetTermios, unsafe.Pointer(&t)); err != nil {
		return nil, err
	}
	return func() { ioctl(fd, ioctlSetTermios, unsafe.Pointer(&old)) }, nil
}

// onResize sends on ch when the terminal changes size.
func onResize(ch chan<- os.Signal) { signal.Notify(ch, syscall.SIGWINCH) }
