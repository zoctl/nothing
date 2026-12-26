// Package testpipe connects test clients and servers without opening ports.
package testpipe

import (
	"context"
	"net"
)

type Listener struct {
	Conns chan net.Conn
	done  chan struct{}
}

func New() *Listener { return &Listener{Conns: make(chan net.Conn), done: make(chan struct{})} }
func (p *Listener) Accept() (net.Conn, error) {
	select {
	case c := <-p.Conns:
		return c, nil
	case <-p.done:
		return nil, net.ErrClosed
	}
}

func (p *Listener) Done() <-chan struct{} { return p.done }
func (p *Listener) Close() error          { close(p.done); return nil }
func (p *Listener) Addr() net.Addr        { return &net.TCPAddr{IP: net.IPv4(10, 0, 0, 11), Port: 4650} }

func (p *Listener) DialContext(ctx context.Context, _, _ string) (net.Conn, error) {
	a, b := Buffered()
	select {
	case p.Conns <- b:
		return a, nil
	case <-ctx.Done():
	case <-p.done:
	}
	a.Close()
	b.Close()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return nil, net.ErrClosed
}

// Buffered avoids a deadlock when both sides write at once, as in a
// failed TLS handshake. Each pump drains its queue on a peer close.
func Buffered() (net.Conn, net.Conn) {
	a, am := net.Pipe()
	bm, b := net.Pipe()
	pump := func(from, to net.Conn) {
		q := make(chan []byte, 4096)
		go func() {
			defer close(q)
			for {
				buf := make([]byte, 32<<10)
				n, err := from.Read(buf)
				if n > 0 {
					q <- buf[:n]
				}
				if err != nil {
					return
				}
			}
		}()
		go func() {
			for b := range q {
				if _, err := to.Write(b); err != nil {
					break
				}
			}
			to.Close()
			for range q {
			}
		}()
	}
	pump(am, bm)
	pump(bm, am)
	return a, b
}
