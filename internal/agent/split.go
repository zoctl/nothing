package agent

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httputil"
	"os"
	"path/filepath"
)

const supervisorSocket = "/run/nothing-supervisor/api.sock"

// This is only a version label. The supervisor watches the servers itself;
// neither the control process nor the callback socket confirms assignments.
const controlVersion = "/run/nothing-control/version"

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
