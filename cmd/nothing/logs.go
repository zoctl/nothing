package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"hash/fnv"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/spec"
)

const logsUsage = "usage: nothing logs [-n LINES] [-f] [-a] [-run R] [INSTANCE|REGEXP]"

// logsEvery is how often logs -f looks for new instances to follow.
var logsEvery = 3 * time.Second

// logs prints one instance's log as it is, or the logs of every live
// instance whose name matches a regexp (all of them with none), each
// line after its instance's name.
func logs(ctx context.Context, out, errs io.Writer, c *api.Client, args []string) error {
	fs := flag.NewFlagSet("logs", flag.ExitOnError)
	n := fs.Int("n", -1, "lines from the end of each log; -1 for all of it")
	follow := fs.Bool("f", false, "keep printing, and take in new instances that match")
	all := fs.Bool("a", false, "finished instances too")
	run := fs.String("run", "main", "the run: main or a sidecar's name")
	rest := parse(fs, args)
	if len(rest) > 1 {
		return errors.New(logsUsage)
	}
	c.HTTP.Timeout = 0
	pattern := ""
	if len(rest) == 1 {
		pattern = rest[0]
	}
	list := func() ([]*spec.Instance, error) {
		var objs []*spec.Object
		if err := c.Do(ctx, http.MethodGet, "/v1/objects/"+spec.KindInstance, nil, &objs); err != nil {
			return nil, err
		}
		var ins []*spec.Instance
		for _, o := range objs {
			if in, err := spec.Decode[spec.InstanceSpec, spec.InstanceStatus](o); err == nil {
				ins = append(ins, in)
			}
		}
		slices.SortFunc(ins, func(a, b *spec.Instance) int { return strings.Compare(a.Name, b.Name) })
		return ins, nil
	}
	ins, err := list()
	if err != nil {
		return err
	}
	// A name on its own: that log, untouched, as before.
	for _, in := range ins {
		if pattern != "" && in.Name == pattern {
			return c.Do(ctx, http.MethodGet, logsPath(in.Name, *run, *n, *follow), nil, out)
		}
	}
	re, err := regexp.Compile(pattern)
	if err != nil {
		return fmt.Errorf("%q is no instance and no regexp: %v", pattern, err)
	}
	want := func(in *spec.Instance) bool {
		return re.MatchString(in.Name) && (*all || !in.Status.Terminal())
	}

	f, _ := out.(*os.File)
	color := f != nil && isTerminal(int(f.Fd())) && os.Getenv("NO_COLOR") == ""
	w := &prefixed{out: out, color: color}
	for _, in := range ins {
		if want(in) {
			w.grow(in.Name)
		}
	}

	if !*follow {
		var shown []string
		bufs := map[string]*bytes.Buffer{}
		fails := map[string]error{}
		var mu sync.Mutex
		var wg sync.WaitGroup
		for _, in := range ins {
			if !want(in) {
				continue
			}
			shown = append(shown, in.Name)
			wg.Go(func() {
				var b bytes.Buffer
				err := c.Do(ctx, http.MethodGet, logsPath(in.Name, *run, *n, false), nil, &b)
				mu.Lock()
				bufs[in.Name], fails[in.Name] = &b, err
				mu.Unlock()
			})
		}
		wg.Wait()
		if len(shown) == 0 {
			return noneMatch(pattern, *all)
		}
		for _, name := range shown {
			switch err := fails[name]; {
			case err == nil:
				lw := w.line(name)
				lw.Write(bufs[name].Bytes())
				lw.Close()
			case !api.IsNotFound(err):
				fmt.Fprintf(errs, "nothing: %s: %v\n", name, err)
			}
		}
		return nil
	}

	// Follow: a stream per instance, and a look for new ones every so
	// often. An instance seen at the start shows its last n lines; one
	// that comes later, all of its log; a stream that dropped picks up
	// at the end.
	type stream struct {
		live bool // a request is open
		got  bool // it answered once: start at the end next time
		said bool // its error was printed
	}
	streams := map[string]*stream{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	defer wg.Wait()
	start := func(name string, lines int) {
		s := streams[name]
		if s == nil {
			s = &stream{}
			streams[name] = s
		}
		if s.live {
			return
		}
		if s.got {
			lines = 0
		}
		s.live = true
		w.grow(name)
		wg.Go(func() {
			lw := w.line(name)
			err := c.Do(ctx, http.MethodGet, logsPath(name, *run, lines, true), nil, &okWriter{w: lw, ok: func() {
				mu.Lock()
				s.got = true
				mu.Unlock()
			}})
			lw.Close()
			mu.Lock()
			defer mu.Unlock()
			s.live = false
			if err != nil && ctx.Err() == nil && !api.IsNotFound(err) && !s.said {
				s.said = true
				fmt.Fprintf(errs, "nothing: %s: %v\n", name, err)
			}
		})
	}
	first, found := true, false
	for {
		mu.Lock()
		for _, in := range ins {
			if !want(in) {
				continue
			}
			found = true
			lines := -1
			if first {
				lines = *n
			}
			start(in.Name, lines)
		}
		mu.Unlock()
		if first && !found {
			fmt.Fprintln(errs, "nothing: "+noneMatch(pattern, *all).Error()+"; waiting for one")
		}
		first = false
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(logsEvery):
		}
		if next, err := list(); err == nil {
			ins = next
		}
	}
}

func noneMatch(pattern string, all bool) error {
	what := "no live instances"
	if all {
		what = "no instances"
	}
	if pattern != "" {
		what += " match " + pattern
	}
	return errors.New(what)
}

// logsPath asks for the last lines of a log, all of it when lines is
// negative.
func logsPath(name, run string, lines int, follow bool) string {
	q := url.Values{"run": {run}}
	if lines >= 0 {
		q.Set("lines", strconv.Itoa(lines))
	} else {
		q.Set("tail", strconv.FormatInt(1<<40, 10))
	}
	if follow {
		q.Set("follow", "1")
	}
	return "/v1/instances/" + url.PathEscape(name) + "/logs?" + q.Encode()
}

// okWriter calls ok on its first write.
type okWriter struct {
	w    io.Writer
	ok   func()
	once sync.Once
}

func (o *okWriter) Write(p []byte) (int, error) {
	o.once.Do(o.ok)
	return o.w.Write(p)
}

// prefixed writes whole lines from many logs to out, each after its
// instance's name, padded so the lines start together.
type prefixed struct {
	mu    sync.Mutex
	out   io.Writer
	color bool
	width int
}

func (p *prefixed) grow(name string) {
	p.mu.Lock()
	p.width = min(max(p.width, len(name)), 40)
	p.mu.Unlock()
}

var logColors = []string{ansiCyan, ansiGreen, ansiMagenta, ansiYellow, "\x1b[38;5;209m", "\x1b[38;5;111m", "\x1b[38;5;150m", "\x1b[38;5;218m"}

// line is a writer for one instance's log; Close writes a last line that
// had no newline.
func (p *prefixed) line(name string) *lineWriter {
	h := fnv.New32a()
	h.Write([]byte(name))
	return &lineWriter{p: p, name: name, color: logColors[h.Sum32()%uint32(len(logColors))]}
}

type lineWriter struct {
	p           *prefixed
	name, color string
	part        []byte
}

func (l *lineWriter) Write(b []byte) (int, error) {
	l.part = append(l.part, b...)
	i := bytes.LastIndexByte(l.part, '\n')
	if i < 0 {
		return len(b), nil
	}
	err := l.emit(l.part[:i+1])
	l.part = append(l.part[:0], l.part[i+1:]...)
	return len(b), err
}

func (l *lineWriter) Close() error {
	if len(l.part) == 0 {
		return nil
	}
	err := l.emit(append(l.part, '\n'))
	l.part = nil
	return err
}

func (l *lineWriter) emit(lines []byte) error {
	l.p.mu.Lock()
	defer l.p.mu.Unlock()
	prefix := pad(l.name, l.p.width) + " │ "
	if l.p.color {
		prefix = l.color + pad(l.name, l.p.width) + ansiReset + ansiFaint + " │ " + ansiReset
	}
	var b bytes.Buffer
	for len(lines) > 0 {
		i := bytes.IndexByte(lines, '\n')
		b.WriteString(prefix)
		b.Write(lines[:i+1])
		lines = lines[i+1:]
	}
	_, err := l.p.out.Write(b.Bytes())
	return err
}
