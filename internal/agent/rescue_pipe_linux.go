package agent

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"os"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"unsafe"
)

func rescuePair() (parent, child *os.File, err error) {
	pair, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_SEQPACKET|syscall.SOCK_CLOEXEC, 0)
	if err != nil {
		return nil, nil, err
	}
	return os.NewFile(uintptr(pair[0]), "rescue-parent"), os.NewFile(uintptr(pair[1]), "rescue-child"), nil
}

// Borrow the descriptor without File.Fd changing its blocking mode.
func rescueFD(file *os.File, use func(int) error) error {
	raw, err := file.SyscallConn()
	if err != nil {
		return err
	}
	var opErr error
	if err := raw.Control(func(fd uintptr) {
		for {
			opErr = use(int(fd))
			if opErr != syscall.EINTR {
				return
			}
		}
	}); err != nil {
		return err
	}
	return opErr
}

func sendRescue(sock *os.File, x *handoffState) error {
	if x == nil || x.Child.PID <= 1 || x.Child.PassOutput == nil {
		return errors.New("invalid rescue child")
	}
	b, err := json.Marshal(x)
	if err != nil || len(b) > handoffLimit {
		return errors.New("invalid rescue record")
	}
	return x.Child.PassOutput(func(output int) error {
		// Only here is reaping excluded. Pin the PID before it can be reused.
		if runtime.GOARCH != "amd64" && runtime.GOARCH != "arm64" && runtime.GOARCH != "arm" {
			return errors.New("rescue unsupported on this architecture")
		}
		const pidfdOpen = 434 // Linux amd64, arm64 and arm
		fd, _, errno := syscall.Syscall(pidfdOpen, uintptr(x.Child.PID), 0, 0)
		if errno != 0 {
			return os.NewSyscallError("pidfd_open", errno)
		}
		defer syscall.Close(int(fd))
		if err := liveRescueChild(int(fd)); err != nil {
			return err
		}
		rights := syscall.UnixRights(output, int(fd))
		return rescueFD(sock, func(s int) error {
			return syscall.Sendmsg(s, b, rights, nil, syscall.MSG_DONTWAIT|syscall.MSG_NOSIGNAL)
		})
	})
}

// Send the high-water mark independently even if the assignment isn't
// ready for another checkpoint. Ordered packets survive the sender's exit.
func sendFloor(sock *os.File, floor uint64) error {
	var b [9]byte
	binary.BigEndian.PutUint64(b[1:], floor)
	return rescueFD(sock, func(fd int) error {
		return syscall.Sendmsg(fd, b[:], nil, nil, syscall.MSG_NOSIGNAL|syscall.MSG_DONTWAIT)
	})
}

type rescueRecord struct {
	floor uint64
	state handoffState
	fds   []int // output reader, then pidfd
}

func (r *rescueRecord) close() {
	if r == nil {
		return
	}
	for _, fd := range r.fds {
		syscall.Close(fd)
	}
	r.fds = nil
}

func receiveRescue(sock *os.File) (*rescueRecord, error) {
	var b [handoffLimit]byte
	oob := make([]byte, syscall.CmsgSpace(2*4))
	var n, oobn, flags int
	if err := rescueFD(sock, func(s int) error {
		var err error
		n, oobn, flags, _, err = syscall.Recvmsg(s, b[:], oob, syscall.MSG_CMSG_CLOEXEC)
		return err
	}); err != nil {
		return nil, err
	}
	// Linux delivers SCM_RIGHTS as one message and discards excess fds.
	// Even a truncated or empty packet can have installed descriptors.
	msgs, err := syscall.ParseSocketControlMessage(oob[:oobn])
	if err != nil {
		return nil, err
	}
	var r rescueRecord
	for _, msg := range msgs {
		fds, err := syscall.ParseUnixRights(&msg)
		if err == nil {
			r.fds = append(r.fds, fds...)
		}
	}
	if flags&(syscall.MSG_TRUNC|syscall.MSG_CTRUNC) != 0 {
		r.close()
		return nil, errors.New("truncated rescue packet")
	}
	if n == 0 && oobn == 0 {
		return nil, io.EOF
	}
	if n == 9 && b[0] == 0 && oobn == 0 {
		if r.floor = binary.BigEndian.Uint64(b[1:9]); r.floor != 0 {
			return &r, nil
		}
	}
	if len(msgs) != 1 || len(r.fds) != 2 || r.fds[0] < 3 || r.fds[1] < 3 ||
		json.Unmarshal(b[:n], &r.state) != nil || r.state.Child.PID <= 1 {
		r.close()
		return nil, errors.New("invalid rescue packet")
	}
	var st syscall.Stat_t
	mode, _, errno := syscall.Syscall(syscall.SYS_FCNTL, uintptr(r.fds[0]), syscall.F_GETFL, 0)
	if errno != 0 || mode&syscall.O_ACCMODE != syscall.O_RDONLY ||
		syscall.Fstat(r.fds[0], &st) != nil || st.Mode&syscall.S_IFMT != syscall.S_IFIFO {
		r.close()
		return nil, errors.New("expected rescue pipe reader")
	}
	return &r, nil
}

// take runs after reparenting, before any competing waiter for this child.
func (r *rescueRecord) take() (*handoffState, error) {
	if r == nil || len(r.fds) != 2 {
		return nil, errors.New("rescue record already consumed")
	}
	defer r.close()
	pidfd := r.fds[1]
	info, err := os.ReadFile("/proc/self/fdinfo/" + strconv.Itoa(pidfd))
	if err != nil {
		return nil, err
	}
	for line := range strings.SplitSeq(string(info), "\n") {
		pid, ok := strings.CutPrefix(line, "Pid:")
		if !ok {
			continue
		}
		if strings.TrimSpace(pid) != strconv.Itoa(r.state.Child.PID) {
			break
		}
		if err := liveRescueChild(pidfd); err != nil {
			return nil, err
		}
		r.state.Child.FD = r.fds[0]
		r.fds = r.fds[1:]
		return &r.state, nil
	}
	return nil, errors.New("rescue pidfd does not match child")
}

func liveRescueChild(pidfd int) error {
	const pPIDFD = 3
	for {
		// waitid succeeds for zombies too. Linux clears si_signo when
		// WNOHANG finds no exit, and WNOWAIT leaves any status untouched.
		info := [32]int32{-1} // Linux siginfo_t, si_signo first
		_, _, errno := syscall.Syscall6(syscall.SYS_WAITID, pPIDFD, uintptr(pidfd), uintptr(unsafe.Pointer(&info)), syscall.WEXITED|syscall.WNOWAIT|syscall.WNOHANG, 0, 0)
		if errno == syscall.EINTR {
			continue
		}
		if errno != 0 {
			return os.NewSyscallError("waitid", errno)
		}
		if info[0] != 0 {
			return errors.New("rescue child exited")
		}
		return nil
	}
}
