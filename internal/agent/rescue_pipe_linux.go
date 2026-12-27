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

	"github.com/zoctl/nothing/internal/node"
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
		return sendCheckpoint(sock, b, []node.Transfer{x.Child}, []int{output})
	})
}

func sendFallback(sock *os.File, x *handoffState, outputs []int) error {
	children := append([]node.Transfer{x.Child}, x.Child.Peers...)
	b, err := json.Marshal(x)
	if err != nil || len(children) > node.MaxHandoff || len(outputs) != len(children) || len(b) > handoffLimit*len(children) {
		return errors.New("invalid fallback record")
	}
	return sendCheckpoint(sock, b, children, outputs)
}

// Waiters are frozen. Pin all PIDs and pass every handle in one ordered
// packet: a short send must never arm a partial set.
func sendCheckpoint(sock *os.File, b []byte, children []node.Transfer, outputs []int) error {
	if runtime.GOARCH != "amd64" && runtime.GOARCH != "arm64" && runtime.GOARCH != "arm" {
		return errors.New("rescue unsupported on this architecture")
	}
	var handles []int
	for i, x := range children {
		const pidfdOpen = 434 // Linux amd64, arm64 and arm
		fd, _, errno := syscall.Syscall(pidfdOpen, uintptr(x.PID), 0, 0)
		if errno != 0 {
			return os.NewSyscallError("pidfd_open", errno)
		}
		defer syscall.Close(int(fd))
		if err := liveRescueChild(int(fd)); err != nil {
			return err
		}
		handles = append(handles, outputs[i], int(fd))
	}
	rights := syscall.UnixRights(handles...)
	return rescueFD(sock, func(s int) error {
		return syscall.Sendmsg(s, b, rights, nil, syscall.MSG_DONTWAIT|syscall.MSG_NOSIGNAL)
	})
}

// Send the high-water mark even without a new checkpoint. Zero explicitly
// retires a fallback record. Ordered packets survive the sender's exit.
func sendFloor(sock *os.File, floor uint64) error {
	var b [9]byte
	binary.BigEndian.PutUint64(b[1:], floor)
	return rescueFD(sock, func(fd int) error {
		return syscall.Sendmsg(fd, b[:], nil, nil, syscall.MSG_NOSIGNAL|syscall.MSG_DONTWAIT)
	})
}

type rescueRecord struct {
	discard bool
	floor   uint64
	state   handoffState
	fds     []int // pairs of output reader and pidfd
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

func receiveCheckpoint(sock *os.File, fallback bool) (*rescueRecord, error) {
	limit := 1
	if fallback {
		limit = node.MaxHandoff
	}
	b := make([]byte, limit*handoffLimit)
	oob := make([]byte, syscall.CmsgSpace(limit*2*4))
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
		if fallback {
			return &rescueRecord{discard: true}, nil
		}
	}
	if len(msgs) != 1 || json.Unmarshal(b[:n], &r.state) != nil || len(r.fds) != 2*(1+len(r.state.Child.Peers)) || len(r.state.Child.Peers) >= limit {
		r.close()
		return nil, errors.New("invalid rescue packet")
	}
	seen := map[int]bool{}
	for i, x := range append([]node.Transfer{r.state.Child}, r.state.Child.Peers...) {
		fd := r.fds[2*i]
		var st syscall.Stat_t
		mode, _, errno := syscall.Syscall(syscall.SYS_FCNTL, uintptr(fd), syscall.F_GETFL, 0)
		if x.PID <= 1 || seen[x.PID] || i > 0 && (len(x.Peers) != 0 || x.Index != r.state.Child.Index || x.NodeUID != r.state.Child.NodeUID) {
			r.close()
			return nil, errors.New("inconsistent checkpoint set")
		}
		if fd < 3 || r.fds[2*i+1] < 3 || errno != 0 || mode&syscall.O_ACCMODE != syscall.O_RDONLY ||
			syscall.Fstat(fd, &st) != nil || st.Mode&syscall.S_IFMT != syscall.S_IFIFO {
			r.close()
			return nil, errors.New("expected rescue pipe reader")
		}
		seen[x.PID] = true
	}
	return &r, nil
}

// take runs after reparenting, before any competing waiter for this child.
func (r *rescueRecord) take() (*handoffState, error) {
	if r == nil || len(r.fds) != 2*(1+len(r.state.Child.Peers)) {
		return nil, errors.New("rescue record already consumed")
	}
	defer r.close()
	// Keep ownership of every pipe until the last pidfd passes.
	for i := 0; i < len(r.fds); i += 2 {
		x := &r.state.Child
		if i > 0 {
			x = &x.Peers[i/2-1]
		}
		if err := verifyPID(r.fds[i+1], x.PID); err != nil {
			return nil, err
		}
		x.FD = r.fds[i]
	}
	for i := 1; i < len(r.fds); i += 2 {
		syscall.Close(r.fds[i])
	}
	r.fds = nil
	return &r.state, nil
}

func verifyPID(pidfd, pid int) error {
	info, err := os.ReadFile("/proc/self/fdinfo/" + strconv.Itoa(pidfd))
	if err != nil {
		return err
	}
	for line := range strings.SplitSeq(string(info), "\n") {
		value, ok := strings.CutPrefix(line, "Pid:")
		if !ok {
			continue
		}
		if strings.TrimSpace(value) != strconv.Itoa(pid) {
			break
		}
		return liveRescueChild(pidfd)
	}
	return errors.New("rescue pidfd does not match child")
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
