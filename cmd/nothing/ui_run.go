package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/spec"
)

const uiUsage = "usage: nothing ui [-d 2s] [KIND [FILTER]]"

// runUI is nothing ui: the loop that feeds keys and the cluster's answers
// to the ui and draws it after each.
func runUI(ctx context.Context, out io.Writer, c *api.Client, args []string) error {
	fs := flag.NewFlagSet("ui", flag.ExitOnError)
	every := fs.Duration("d", 2*time.Second, "time between CPU and memory looks")
	rest := parse(fs, args)
	kind := spec.KindInstance
	if len(rest) > 2 {
		return errors.New(uiUsage)
	}
	if len(rest) > 0 {
		k, ok := spec.KnownKind(rest[0])
		if !ok {
			return fmt.Errorf("no kind %q", rest[0])
		}
		kind = k
	}
	filter := ""
	if len(rest) == 2 {
		filter = rest[1]
	}
	*every = max(*every, 500*time.Millisecond)
	f, _ := out.(*os.File)
	in := int(os.Stdin.Fd())
	if f == nil || !isTerminal(int(f.Fd())) || !isTerminal(in) {
		return errors.New("nothing ui needs a terminal; nothing get and nothing top -n 1 print instead")
	}
	restore, err := rawMode(in)
	if err != nil {
		return err
	}
	defer restore()
	fmt.Fprint(out, "\x1b[?1049h\x1b[?25l")
	defer fmt.Fprint(out, "\x1b[?25h\x1b[?1049l")

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	msgs := make(chan any, 256)
	send := func(m any) {
		select {
		case msgs <- m:
		case <-ctx.Done():
		}
	}
	u := newUI(ctx, c)
	u.color = os.Getenv("NO_COLOR") == ""
	u.spawn = func(f func() any) { go send(f()) }
	u.openLogs = func(v *uiView) {
		lctx, stop := context.WithCancel(ctx)
		v.cancel = stop
		go streamLogs(lctx, c, v.inst, v.run, v.id, send)
	}
	u.root(kind, filter)

	watching := map[string]context.CancelFunc{}
	keep := func() {
		want := u.kinds()
		for k, stop := range watching {
			if !slices.Contains(want, k) {
				stop()
				delete(watching, k)
			}
		}
		for _, k := range want {
			if watching[k] == nil {
				wctx, stop := context.WithCancel(ctx)
				watching[k] = stop
				go watchKind(wctx, c, k, send)
			}
		}
	}
	go watchUsage(ctx, c, *every, send)
	keys := readInput(os.Stdin)
	resize := make(chan os.Signal, 1)
	onResize(resize)
	defer signal.Stop(resize)
	tick := time.NewTicker(time.Second)
	defer tick.Stop()

	var frame bytes.Buffer
	for {
		keep()
		u.width, u.height = termSize(int(f.Fd()))
		if u.width == 0 || u.height == 0 {
			u.width, u.height = 80, 24
		}
		frame.Reset()
		frame.WriteString("\x1b[H")
		frame.WriteString(strings.Join(u.render(), "\x1b[K\n"))
		frame.WriteString("\x1b[K\x1b[J")
		out.Write(frame.Bytes())

		select {
		case <-ctx.Done():
			return nil
		case b, ok := <-keys:
			if !ok {
				return nil
			}
			for _, k := range decodeKeys(b) {
				u.key(k)
			}
		case m := <-msgs:
			u.handle(m)
		case <-resize:
		case <-tick.C: // ages move on
		}
		// Take in whatever else came before drawing again.
		for more := true; more; {
			select {
			case m := <-msgs:
				u.handle(m)
			default:
				more = false
			}
		}
		if u.quit {
			return nil
		}
	}
}

// readInput sends what each read of r brings: a key, or a few, or an
// escape sequence whole.
func readInput(r io.Reader) <-chan []byte {
	ch := make(chan []byte)
	go func() {
		defer close(ch)
		buf := make([]byte, 256)
		for {
			n, err := r.Read(buf)
			if n > 0 {
				ch <- bytes.Clone(buf[:n])
			}
			if err != nil {
				return
			}
		}
	}()
	return ch
}

var escKeys = map[string]string{
	"[A": "up", "[B": "down", "[C": "right", "[D": "left",
	"OA": "up", "OB": "down", "OC": "right", "OD": "left",
	"[H": "home", "[F": "end", "OH": "home", "OF": "end",
	"[1~": "home", "[4~": "end", "[7~": "home", "[8~": "end",
	"[5~": "pgup", "[6~": "pgdn", "[3~": "delete", "[Z": "backtab",
}

// decodeKeys names the keys in one read: printable characters as
// themselves, "enter", "esc", "up", "ctrl-d" and so on.
func decodeKeys(b []byte) []string {
	var keys []string
	for i := 0; i < len(b); {
		c := b[i]
		switch {
		case c == 0x1b:
			if i+1 == len(b) {
				keys = append(keys, "esc")
				i++
				continue
			}
			if b[i+1] != '[' && b[i+1] != 'O' {
				keys = append(keys, "esc") // Alt-x: take it as Esc, then x
				i++
				continue
			}
			j := i + 2
			if b[i+1] == '[' {
				for j < len(b) && (b[j] < 0x40 || b[j] > 0x7e) {
					j++
				}
			}
			j = min(j+1, len(b))
			if k, ok := escKeys[string(b[i+1:j])]; ok {
				keys = append(keys, k)
			}
			i = j
		case c == '\r' || c == '\n':
			keys = append(keys, "enter")
			i++
		case c == '\t':
			keys = append(keys, "tab")
			i++
		case c == 0x7f || c == 0x08:
			keys = append(keys, "backspace")
			i++
		case c < 0x20:
			keys = append(keys, "ctrl-"+string(rune('a'+c-1)))
			i++
		default:
			r, size := utf8.DecodeRune(b[i:])
			if r != utf8.RuneError {
				keys = append(keys, string(r))
			}
			i += size
		}
	}
	return keys
}

// watchKind sends kind's objects now and again each time they change,
// with blocking queries.
func watchKind(ctx context.Context, c *api.Client, kind string, send func(any)) {
	var index uint64
	for ctx.Err() == nil {
		var objs []*spec.Object
		rctx, cancel := context.WithTimeout(ctx, 90*time.Second)
		idx, err := c.Get(rctx, fmt.Sprintf("/v1/objects/%s?index=%d&wait=60s", kind, index), &objs)
		cancel()
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			send(listMsg{kind: kind, err: err})
			index = 0
			select {
			case <-ctx.Done():
			case <-time.After(2 * time.Second):
			}
			continue
		}
		if idx != 0 && idx == index {
			continue // the wait ran out with nothing new
		}
		index = idx
		send(listMsg{kind: kind, objs: objs})
		if idx == 0 {
			// A kind never written has no index to wait past: ask again
			// in a while rather than at once.
			select {
			case <-ctx.Done():
			case <-time.After(5 * time.Second):
			}
		}
	}
}

// watchUsage sends the nodes' usage and Raft's leader every so often: at
// once, a second later so CPU has two looks, then every every.
func watchUsage(ctx context.Context, c *api.Client, every time.Duration, send func(any)) {
	wait := time.Second
	for {
		send(fetchUsage(ctx, c))
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		wait = every
	}
}

func fetchUsage(ctx context.Context, c *api.Client) usageMsg {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var (
		m    usageMsg
		raft struct {
			Leader string
			Peers  []string
		}
		topErr, rafErr error
		wg             sync.WaitGroup
	)
	wg.Add(2)
	go func() { defer wg.Done(); topErr = c.Do(ctx, http.MethodGet, "/v1/top", nil, &m.usage) }()
	go func() { defer wg.Done(); rafErr = c.Do(ctx, http.MethodGet, "/v1/status", nil, &raft) }()
	wg.Wait()
	if api.IsNotFound(topErr) {
		m.noTop, topErr = true, nil
	}
	if topErr != nil && rafErr != nil && topErr.Error() == rafErr.Error() {
		rafErr = nil // the same refusal twice
	}
	if err := errors.Join(topErr, rafErr); err != nil {
		return usageMsg{err: errors.New(strings.ReplaceAll(err.Error(), "\n", "; "))}
	}
	m.leader, m.peers = raft.Leader, len(raft.Peers)
	return m
}

// streamLogs follows an instance's log, sending it as it comes.
func streamLogs(ctx context.Context, c *api.Client, inst, run string, id int, send func(any)) {
	q := url.Values{"run": {run}, "tail": {"262144"}, "follow": {"1"}}
	err := c.Do(ctx, http.MethodGet, "/v1/instances/"+url.PathEscape(inst)+"/logs?"+q.Encode(), nil,
		writerFunc(func(p []byte) (int, error) {
			send(logMsg{id: id, data: bytes.Clone(p)})
			return len(p), nil
		}))
	if ctx.Err() != nil {
		return
	}
	send(logMsg{id: id, end: true, err: err})
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }
