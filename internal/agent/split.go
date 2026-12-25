package agent

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httputil"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"syscall"
)

const supervisorSocket = "/run/nothing-supervisor/api.sock"

// This is only a version label. The supervisor watches the servers itself;
// neither the control process nor the callback socket confirms assignments.
const controlVersion = "/run/nothing-control/version"

// On Linux /proc identifies the running image even after a deploy replaces
// its path. Never execute the replacement to ask its version.
func runningBinary() os.FileInfo {
	if runtime.GOOS != "linux" {
		return nil
	}
	fi, _ := os.Stat("/proc/self/exe")
	return fi
}

// Keep the plain version file readable by older supervisors. The extra
// file ties that label to the control binary, not to a later install.
func binaryStamp(fi os.FileInfo, version string) string {
	st := fi.Sys().(*syscall.Stat_t)
	return fmt.Sprintf("%d:%d:%s", st.Dev, st.Ino, version)
}

func installedProbe(path string, self os.FileInfo, version, controlFile string) func(string) string {
	if path == "" || self == nil {
		return nil
	}
	return func(control string) string {
		fi, err := os.Stat(path)
		if err != nil {
			return ""
		}
		if os.SameFile(fi, self) {
			return version
		}
		if controlFile != "" && control != "supervisor-only" {
			b, err := os.ReadFile(controlFile + ".id")
			if err == nil && string(b) == binaryStamp(fi, control) {
				return control
			}
		}
		return ""
	}
}

// A stamp left by an abrupt control exit isn't enough to restart on.
func liveControl(path, controlFile string) bool {
	b, err := os.ReadFile(controlFile + ".pid")
	if err != nil {
		return false
	}
	pid, err := strconv.Atoi(string(b))
	if err != nil || pid <= 0 || pid == os.Getpid() {
		return false
	}
	fi, err := os.Stat(fmt.Sprintf("/proc/%d/exe", pid))
	if err != nil {
		return false
	}
	installed, err := os.Stat(path)
	return err == nil && installed.Mode().IsRegular() && installed.Mode().Perm()&0111 != 0 && os.SameFile(fi, installed)
}

// The public handler authenticates callbacks before forwarding them here.
// Only the two system services can reach this socket.
func listenSupervisor(path string) (net.Listener, error) {
	d, err := os.Lstat(filepath.Dir(path))
	if err != nil {
		return nil, err
	}
	if !d.IsDir() || d.Mode().Perm()&0077 != 0 {
		return nil, fmt.Errorf("supervisor requires a private runtime directory")
	}
	if f, err := os.Lstat(path); err == nil && f.Mode()&os.ModeSocket != 0 {
		if c, err := net.Dial("unix", path); err == nil {
			c.Close()
			return nil, fmt.Errorf("supervisor already running")
		}
		if err := os.Remove(path); err != nil {
			return nil, err
		}
	}
	return net.Listen("unix", path)
}

func supervisorProxy(path string) http.Handler {
	return &httputil.ReverseProxy{Rewrite: func(p *httputil.ProxyRequest) {
		p.Out.URL.Scheme = "http"
		p.Out.URL.Host = "supervisor"
		p.Out.Header.Del("Authorization")
	}, Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", path)
	}}, FlushInterval: -1}
}
