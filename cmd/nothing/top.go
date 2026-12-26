package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/node"
	"github.com/zoctl/nothing/internal/server"
	"github.com/zoctl/nothing/internal/spec"
)

// topSnap is one look at the cluster: its objects, and what each node's
// agent says it uses.
type topSnap struct {
	at        time.Time
	leader    string // the leader's node, or its address
	peers     int
	nodes     []*spec.Node
	instances []*spec.Instance
	usage     map[string]server.TopNode // by node
}

// topOpts is how the screen looks; keys change it.
type topOpts struct {
	sort          string // cpu, mem, name, node or restarts
	all           bool   // finished instances too
	node          string // only this node
	color         bool
	width, height int  // 0 for no limit
	keys          bool // say which keys do what
	// Where the nodes and the instances are scrolled to; the keys
	// scroll the nodes when onNodes, the instances when not.
	nodes, insts topScroll
	onNodes      bool
	// Each node's CPU, 0 to 1, a look at a time, the last topHist.
	hist topHistory
}

const topHist = 60

// topScroll is where a list is scrolled to: at is the first row shown,
// page the rows that fit and last the furthest at goes. fit sets them.
type topScroll struct{ at, page, last int }

// fit is what of rows fits in room lines from s.at on, the last line
// saying what's above and below when they don't all fit, and keeps s in
// bounds.
func (s *topScroll) fit(rows []string, room int, paint func(code, s string) string) []string {
	if room >= len(rows) {
		*s = topScroll{page: len(rows)}
		return rows
	}
	page := max(0, room-1)
	s.page, s.last = page, 0
	if page > 0 {
		s.last = len(rows) - page
	}
	s.at = max(0, min(s.at, s.last))
	if room <= 0 {
		return nil
	}
	out := slices.Clone(rows[s.at : s.at+page])
	var more []string
	if s.at > 0 {
		more = append(more, fmt.Sprintf("%d above", s.at))
	}
	if below := len(rows) - s.at - page; below > 0 {
		more = append(more, fmt.Sprintf("%d more", below))
	}
	return append(out, paint(ansiDim, " … "+strings.Join(more, ", ")))
}

// record adds each node's CPU between prev and cur to h.
func (h topHistory) record(cur, prev *topSnap) {
	for _, n := range cur.nodes {
		var pu *node.Usage
		if prev != nil {
			pu = prev.usage[n.Name].Usage
		}
		s := append(h[n.Name], nodeCPU(cur.usage[n.Name].Usage, pu))
		h[n.Name] = s[max(0, len(s)-topHist):]
	}
}

type topHistory map[string][]float64

var topSorts = map[string]string{"c": "cpu", "m": "mem", "n": "name", "o": "node", "r": "restarts"}

// What a key asks of top, least to most.
const (
	topIgnore = iota
	topDraw
	topRefresh
	topQuit
)

// key takes one key, as decodeKeys names it: tab hops between the
// nodes and the instances, and j and k, the arrows, the page keys, g and
// G scroll the one it's on as nothing ui does; the rest sort, show
// finished instances, refresh or quit.
func (o *topOpts) key(k string) int {
	s := &o.insts
	if o.onNodes {
		s = &o.nodes
	}
	switch k {
	case "q", "Q":
		return topQuit
	case " ":
		return topRefresh
	case "tab", "backtab":
		o.onNodes = !o.onNodes
	case "j", "down":
		s.at++
	case "k", "up":
		s.at--
	case "pgdn", "ctrl-f":
		s.at += max(1, s.page)
	case "pgup", "ctrl-b":
		s.at -= max(1, s.page)
	case "g", "home":
		s.at = 0
	case "G", "end":
		s.at = s.last
	case "a":
		o.all, o.insts.at = !o.all, 0
	default:
		if topSorts[k] == "" {
			return topIgnore
		}
		o.sort, o.insts.at = topSorts[k], 0
	}
	s.at = max(0, min(s.at, s.last))
	return topDraw
}

func top(ctx context.Context, out io.Writer, c *api.Client, args []string) error {
	fs := flag.NewFlagSet("top", flag.ExitOnError)
	every := fs.Duration("d", 2*time.Second, "time between refreshes")
	frames := fs.Int("n", 0, "screens before quitting: 0 runs until q (1 when not on a terminal)")
	sortBy := fs.String("s", "cpu", "sort instances by cpu, mem, name, node or restarts")
	all := fs.Bool("a", false, "show finished instances too")
	only := fs.String("node", "", "only this node and its instances")
	if rest := parse(fs, args); len(rest) > 0 {
		return errors.New("usage: nothing top [-d 2s] [-n N] [-s cpu|mem|name|node|restarts] [-a] [-node NODE]")
	}
	known := false
	for _, s := range topSorts {
		known = known || s == *sortBy
	}
	if !known {
		return fmt.Errorf("-s %s: cpu, mem, name, node or restarts", *sortBy)
	}
	*every = max(*every, 500*time.Millisecond)
	o := topOpts{sort: *sortBy, all: *all, node: *only, hist: topHistory{}}

	f, _ := out.(*os.File)
	tty := f != nil && isTerminal(int(f.Fd()))
	if !tty && *frames == 0 {
		*frames = 1
	}
	cur, err := fetchTop(ctx, c)
	if err != nil {
		return err
	}
	var keys <-chan []byte
	if tty {
		if restore, err := keyMode(int(os.Stdin.Fd())); err == nil {
			defer restore()
			keys = readInput(os.Stdin)
			o.keys = true
		}
		// The alternate screen, as htop: the shell's comes back after.
		fmt.Fprint(out, "\x1b[?1049h\x1b[?25l")
		defer fmt.Fprint(out, "\x1b[?25h\x1b[?1049l")
		o.color = os.Getenv("NO_COLOR") == ""
	}
	draw := func(prev *topSnap, fetchErr error) {
		var b bytes.Buffer
		if tty {
			o.width, o.height = termSize(int(f.Fd()))
			b.WriteString("\x1b[H")
			b.WriteString(strings.Join(renderTop(cur, prev, &o, fetchErr), "\x1b[K\n"))
			b.WriteString("\x1b[K\x1b[J")
		} else {
			for _, l := range renderTop(cur, prev, &o, fetchErr) {
				b.WriteString(l + "\n")
			}
		}
		out.Write(b.Bytes())
	}
	// CPU use is a difference: the first screen has none, and the next
	// comes a second later.
	if tty {
		draw(nil, nil)
	}
	select {
	case <-ctx.Done():
		return nil
	case <-time.After(time.Second):
	}
	var prev *topSnap
	for frame := 1; ; frame++ {
		next, fetchErr := fetchTop(ctx, c)
		switch {
		case fetchErr == nil:
			prev, cur = cur, next
			o.hist.record(cur, prev)
		case ctx.Err() != nil:
			return nil
		case !tty:
			return fetchErr
		}
		if !tty && frame > 1 {
			fmt.Fprintln(out)
		}
		draw(prev, fetchErr)
		if *frames > 0 && frame >= *frames {
			return nil
		}
		timer := time.NewTimer(*every)
	wait:
		for {
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil
			case <-timer.C:
				break wait
			case b, ok := <-keys:
				if !ok {
					keys = nil
					continue
				}
				act := topIgnore
				for _, k := range decodeKeys(b) {
					act = max(act, o.key(k))
				}
				switch act {
				case topQuit:
					timer.Stop()
					return nil
				case topRefresh:
					timer.Stop()
					break wait
				case topDraw:
					draw(prev, fetchErr)
				}
			}
		}
	}
}

// fetchTop asks for the nodes' usage, the nodes, the instances and Raft
// at once.
func fetchTop(ctx context.Context, c *api.Client) (*topSnap, error) {
	var (
		usage      []server.TopNode
		nodes, ins []*spec.Object
		raft       struct {
			Leader string
			Peers  []string
		}
		errs [4]error
		wg   sync.WaitGroup
	)
	calls := []func() error{
		func() error { return c.Do(ctx, http.MethodGet, "/v1/top", nil, &usage) },
		func() error { return c.Do(ctx, http.MethodGet, "/v1/objects/"+spec.KindNode, nil, &nodes) },
		func() error { return c.Do(ctx, http.MethodGet, "/v1/objects/"+spec.KindInstance, nil, &ins) },
		func() error { return c.Do(ctx, http.MethodGet, "/v1/status", nil, &raft) },
	}
	for k, call := range calls {
		wg.Add(1)
		go func() { defer wg.Done(); errs[k] = call() }()
	}
	wg.Wait()
	if api.IsNotFound(errs[0]) {
		return nil, errors.New("this server has no /v1/top: it's older than this nothing")
	}
	if err := errors.Join(errs[:3]...); err != nil {
		return nil, err
	}
	s := &topSnap{at: time.Now(), peers: len(raft.Peers), leader: raft.Leader, usage: map[string]server.TopNode{}}
	for _, u := range usage {
		s.usage[u.Node] = u
	}
	for _, o := range nodes {
		if n, err := spec.Decode[spec.NodeSpec, spec.NodeStatus](o); err == nil {
			s.nodes = append(s.nodes, n)
			if n.Status.Address != "" && n.Status.Address == raft.Leader {
				s.leader = n.Name
			}
		}
	}
	for _, o := range ins {
		if in, err := spec.Decode[spec.InstanceSpec, spec.InstanceStatus](o); err == nil {
			s.instances = append(s.instances, in)
		}
	}
	sort.Slice(s.nodes, func(i, j int) bool { return s.nodes[i].Name < s.nodes[j].Name })
	return s, nil
}

// topRow is one instance on the screen.
type topRow struct {
	in    *spec.Instance
	cpu   float64 // percent of one CPU; negative when unknown
	mem   uint64
	procs int
	seen  bool // its node said what it uses
}

// rows joins the instances with their usage; CPU needs prev.
func (s *topSnap) rows(prev *topSnap) []topRow {
	type sample struct {
		u  node.InstanceUsage
		at time.Time
	}
	// A UID is the index the object was made at: one batch makes many
	// with the same, so the name goes with it.
	type key struct {
		name string
		uid  uint64
	}
	index := func(s *topSnap) map[key]sample {
		m := map[key]sample{}
		if s == nil {
			return m
		}
		for _, tn := range s.usage {
			if tn.Usage == nil {
				continue
			}
			for _, iu := range tn.Usage.Instances {
				m[key{iu.Name, iu.UID}] = sample{iu, tn.Usage.Time}
			}
		}
		return m
	}
	now, before := index(s), index(prev)
	out := make([]topRow, 0, len(s.instances))
	for _, in := range s.instances {
		r := topRow{in: in, cpu: -1}
		k := key{in.Name, in.UID}
		if cur, ok := now[k]; ok && cur.u.Procs > 0 {
			r.seen, r.mem, r.procs = true, cur.u.Memory, cur.u.Procs
			if old, ok := before[k]; ok && old.u.Procs > 0 {
				if dt := cur.at.Sub(old.at).Seconds(); dt > 0 {
					r.cpu = max(0, (cur.u.CPU-old.u.CPU)/dt*100)
				}
			}
		}
		out = append(out, r)
	}
	return out
}

// nodeCPU is the share of all a node's CPUs in use, 0 to 1; negative when
// unknown.
func nodeCPU(cur, prev *node.Usage) float64 {
	if cur == nil {
		return -1
	}
	if cur.CPUTotal == 0 {
		return cur.CPUPercent / 100
	}
	if prev == nil || cur.CPUTotal <= prev.CPUTotal {
		return -1
	}
	return max(0, (cur.CPUBusy-prev.CPUBusy)/(cur.CPUTotal-prev.CPUTotal))
}

// renderTop draws one screen as lines, each cut to o.width; with
// o.height, the nodes and the instances share what's left of it, each
// showing what fits from where it's scrolled to (o.nodes, o.insts).
func renderTop(cur, prev *topSnap, o *topOpts, fetchErr error) []string {
	paint := func(code, s string) string { return paintIf(o.color, code, s) }
	var lines []string
	add := func(s string) { lines = append(lines, clip(s, o.width, o.color)) }
	sep := paint(ansiFaint, "  │  ")

	// Header: the time, Raft, nodes and instances.
	ready := 0
	phases := map[string]int{}
	for _, n := range cur.nodes {
		if n.Status.Ready {
			ready++
		}
	}
	for _, in := range cur.instances {
		p := in.Status.Phase
		if p == "" {
			p = spec.PhasePending
		}
		phases[p]++
	}
	var counts []string
	for _, p := range []string{spec.PhaseRunning, spec.PhasePending, spec.PhaseFailed, spec.PhaseLost, spec.PhaseSucceeded, spec.PhaseStopped} {
		if phases[p] > 0 {
			counts = append(counts, dot(phaseColor(p), o.color)+fmt.Sprintf(" %d %s", phases[p], p))
		}
	}
	leader := paint(ansiRed, "no leader")
	if cur.leader != "" {
		leader = "leader " + paint(ansiCyan+ansiBold, cur.leader) + paint(ansiDim, fmt.Sprintf(" of %d servers", cur.peers))
	}
	nodes := fmt.Sprintf("%d/%d", ready, len(cur.nodes))
	if ready < len(cur.nodes) {
		nodes = paint(ansiYellow, nodes)
	}
	insts := paint(ansiDim, "no instances")
	if len(counts) > 0 {
		insts = strings.Join(counts, "  ")
	}
	add(badge("nothing top", o.color) + "  " + paint(ansiDim, cur.at.Format("15:04:05")) + sep + leader + sep +
		"nodes " + nodes + " ready" + sep + insts)
	if fetchErr != nil {
		add(paint(ansiRed, "✗ refresh failed: "+fetchErr.Error()) + paint(ansiDim, " (showing "+cur.at.Format("15:04:05")+")"))
	}

	// A line per node: meters as htop's, and CPU's history.
	inner, histW := 20, 24
	switch {
	case o.width == 0, o.width >= 190:
	case o.width >= 150:
		inner, histW = 14, 16
	case o.width >= 120:
		inner, histW = 10, 10
	default:
		inner, histW = 10, 0
	}
	nameW := 4
	running := map[string]int{}
	for _, in := range cur.instances {
		if !in.Status.Terminal() {
			running[in.Spec.Node]++
		}
	}
	for _, n := range cur.nodes {
		if o.node == "" || n.Name == o.node {
			nameW = max(nameW, min(utf8.RuneCountInString(n.Name), 24))
		}
	}
	var nodeLines []string
	for _, n := range cur.nodes {
		if o.node != "" && n.Name != o.node {
			continue
		}
		state, note := ansiGreen, ""
		switch {
		case n.Spec.Drain:
			state, note = ansiYellow, "  "+paint(ansiYellow, "draining")
		case n.Spec.Unschedulable:
			state, note = ansiYellow, "  "+paint(ansiYellow, "cordoned")
		case n.Status.RecoveryOnly:
			note = "  recovery only"
		}
		if !n.Status.Ready {
			state = ansiRed
		}
		name := dot(state, o.color) + " " + paint(ansiCyan+ansiBold, pad(n.Name, nameW))
		if n.Name == cur.leader {
			name += paint(ansiYellow, "★")
		} else {
			name += " "
		}
		tn := cur.usage[n.Name]
		if tn.Usage == nil {
			why := tn.Error
			if why == "" {
				why = "no answer"
			}
			if !n.Status.Ready {
				why = "not ready"
				if n.Status.Message != "" {
					why += ": " + n.Status.Message
				}
			}
			nodeLines = append(nodeLines, fmt.Sprintf("%s  %s  %s%s", name, paint(ansiRed, why), plural(running[n.Name], "instance"), note))
			continue
		}
		u := tn.Usage
		var pu *node.Usage
		if prev != nil {
			pu = prev.usage[n.Name].Usage
		}
		cpu := nodeCPU(u, pu)
		cpuLabel := "-"
		if cpu >= 0 {
			cpuLabel = fmt.Sprintf("%.1f%%", cpu*100)
		}
		mem, memLabel := -1.0, "-"
		if u.MemTotal > 0 {
			mem = float64(u.MemUsed) / float64(u.MemTotal)
			memLabel = human(u.MemUsed) + "/" + human(u.MemTotal)
			if u.MemUsed == 0 {
				memLabel = human(u.MemTotal)
			}
		}
		line := fmt.Sprintf("%s %s %s %s", name, paint(ansiDim, "cpu"), meter(cpu, inner, o.color), lpad(cpuLabel, 6))
		if histW > 0 {
			line += " " + spark(o.hist[n.Name], histW, o.color)
		}
		line += fmt.Sprintf("  %s %s %s", paint(ansiDim, "mem"), meter(mem, inner, o.color), pad(memLabel, 11))
		line += fmt.Sprintf("  %s %.2f %.2f %.2f  %s  %s  %s  %s%s",
			paint(ansiDim, "load"), u.Load[0], u.Load[1], u.Load[2], plural(u.CPUs, "cpu"),
			paint(ansiDim, "up ")+uptime(u.Uptime), plural(u.Procs, "proc"), plural(running[n.Name], "instance"), note)
		nodeLines = append(nodeLines, line)
	}

	// The instances.
	rows := cur.rows(prev)
	shown := rows[:0:0]
	for _, r := range rows {
		if (o.all || !r.in.Status.Terminal()) && (o.node == "" || r.in.Spec.Node == o.node) {
			shown = append(shown, r)
		}
	}
	sortRows(shown, o.sort)
	cols := []string{"INSTANCE", "OWNER", "NODE", "PHASE", "READY", "CPU%", "MEM", "PROCS", "RESTARTS", "AGE", "MESSAGE"}
	sortCol := map[string]int{"name": 0, "node": 2, "cpu": 5, "mem": 6, "restarts": 8}[o.sort]
	right := map[int]bool{5: true, 6: true, 7: true, 8: true, 9: true}
	cells := [][]string{}
	for _, r := range shown {
		phase := "● " + dash(r.in.Status.Phase)
		if r.in.Spec.Desired == spec.DesiredStop && !r.in.Status.Terminal() {
			phase += ",stopping"
		}
		ready := "✗"
		if r.in.Status.Ready {
			ready = "✓"
		}
		cpu, mem, procs := "-", "-", "-"
		if r.seen {
			mem, procs = human(r.mem), fmt.Sprint(r.procs)
			if r.cpu >= 0 {
				cpu = fmt.Sprintf("%.1f", r.cpu)
			}
		}
		since := r.in.Status.Started
		if since.IsZero() {
			since = r.in.Created
		}
		msg := r.in.Status.Message
		if msg == "" {
			msg = r.in.Spec.Reason
		}
		cells = append(cells, []string{r.in.Name, r.in.Owner, r.in.Spec.Node, phase, ready, cpu, mem, procs,
			fmt.Sprint(r.in.Status.Restarts), age(since), msg})
	}
	widths := make([]int, len(cols))
	for k, c := range cols {
		widths[k] = utf8.RuneCountInString(c) + 1 // room for the sort arrow
		for _, row := range cells {
			widths[k] = min(max(widths[k], utf8.RuneCountInString(row[k])), 40)
		}
	}
	format := func(row []string) string {
		var b strings.Builder
		b.WriteByte(' ')
		for k, c := range row {
			if k > 0 {
				b.WriteString("  ")
			}
			if k == len(row)-1 {
				b.WriteString(c) // the message runs to the edge
			} else if right[k] {
				b.WriteString(lpad(c, widths[k]))
			} else {
				b.WriteString(pad(c, widths[k]))
			}
		}
		return strings.TrimRight(b.String(), " ")
	}
	heads := slices.Clone(cols)
	heads[sortCol] += "▼"
	if sortCol == 0 || sortCol == 2 {
		heads[sortCol] = cols[sortCol] + "▲"
	}
	// A list's heading: a bar across the screen on the one the keys
	// scroll, dim on the other.
	heading := func(s string, focus bool) string {
		switch {
		case !o.color:
			return s
		case !focus:
			return paint(ansiDim, s)
		case o.width > 0:
			s = pad(s, o.width)
		}
		return ansiHead + s + ansiReset
	}
	var instLines []string
	for k, row := range cells {
		line := format(row)
		switch p := shown[k].in.Status.Phase; p {
		case spec.PhaseFailed, spec.PhaseLost, "", spec.PhasePending, spec.PhaseSucceeded, spec.PhaseStopped:
			line = paint(phaseColor(p), line)
		default:
			if o.color {
				line = strings.Replace(line, "●", dot(phaseColor(p), true), 1)
				line = strings.Replace(line, "✓", paint(ansiGreen, "✓"), 1)
			}
		}
		instLines = append(instLines, line)
	}
	if len(instLines) == 0 {
		instLines = []string{paint(ansiDim, " no instances")}
	}

	// Each list gets all it needs when the screen has room; when not,
	// the nodes get at least half and the instances what's left.
	nodeRoom, instRoom := len(nodeLines), len(instLines)
	if o.height > 0 {
		// Past what's drawn: the two headings, the line between and
		// the keys.
		avail := max(0, o.height-len(lines)-4)
		if nodeRoom+instRoom > avail {
			nodeRoom = min(nodeRoom, max(avail-instRoom, (avail+1)/2))
			instRoom = avail - nodeRoom
		}
	}
	add(heading("  NODE", o.onNodes))
	for _, l := range o.nodes.fit(nodeLines, nodeRoom, paint) {
		add(l)
	}
	add("")
	add(heading(format(heads), !o.onNodes))
	for _, l := range o.insts.fit(instLines, instRoom, paint) {
		add(l)
	}

	footer := ""
	if o.keys {
		other := "nodes"
		if o.onNodes {
			other = "instances"
		}
		var keys []string
		for _, k := range [][2]string{{"q", "quit"}, {"tab", other}, {"j k", "scroll"}, {"c", "cpu"}, {"m", "memory"}, {"n", "name"}, {"o", "node"},
			{"r", "restarts"}, {"a", "all"}, {"space", "refresh"}} {
			keys = append(keys, keyHint(k[0], k[1], o.color))
		}
		footer = strings.Join(keys, "  ") + "  " + paint(ansiDim, "sorted by "+o.sort)
		if o.all {
			footer += paint(ansiDim, ", all")
		}
	}
	if footer != "" {
		if o.height > 0 {
			for len(lines) < o.height-1 {
				lines = append(lines, "")
			}
		}
		add(footer)
	}
	return lines
}

// lpad right-aligns s in w characters.
func lpad(s string, w int) string {
	return strings.Repeat(" ", max(0, w-utf8.RuneCountInString(s))) + s
}

func sortRows(rows []topRow, by string) {
	sort.SliceStable(rows, func(i, j int) bool {
		a, b := rows[i], rows[j]
		switch by {
		case "cpu":
			if a.cpu != b.cpu {
				return a.cpu > b.cpu
			}
			if a.mem != b.mem {
				return a.mem > b.mem
			}
		case "mem":
			if a.mem != b.mem {
				return a.mem > b.mem
			}
		case "node":
			if a.in.Spec.Node != b.in.Spec.Node {
				return a.in.Spec.Node < b.in.Spec.Node
			}
		case "restarts":
			if a.in.Status.Restarts != b.in.Status.Restarts {
				return a.in.Status.Restarts > b.in.Status.Restarts
			}
		}
		return a.in.Name < b.in.Name
	})
}

// clip cuts s to w visible characters, skipping escape sequences; w 0
// leaves it whole.
func clip(s string, w int, color bool) string {
	if w <= 0 {
		return s
	}
	var b strings.Builder
	n := 0
	for i := 0; i < len(s); {
		if s[i] == 0x1b {
			j := i + 1
			for j < len(s) && (s[j] < '@' || s[j] > '~' || j == i+1) {
				j++
			}
			b.WriteString(s[i:min(j+1, len(s))])
			i = j + 1
			continue
		}
		if n == w {
			if color {
				b.WriteString(ansiReset)
			}
			break
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		b.WriteRune(r)
		n++
		i += size
	}
	return b.String()
}

// pad fills s with spaces to w characters, or cuts it to w.
func pad(s string, w int) string {
	n := utf8.RuneCountInString(s)
	if n > w {
		r := []rune(s)
		return string(r[:max(0, w-1)]) + "…"
	}
	return s + strings.Repeat(" ", w-n)
}

func plural(n int, what string) string {
	if n == 1 {
		return "1 " + what
	}
	return fmt.Sprintf("%d %ss", n, what)
}

func human(b uint64) string {
	switch {
	case b >= 1<<30:
		return fmt.Sprintf("%.1fG", float64(b)/(1<<30))
	case b >= 1<<20:
		return fmt.Sprintf("%.0fM", float64(b)/(1<<20))
	case b >= 1<<10:
		return fmt.Sprintf("%.0fK", float64(b)/(1<<10))
	}
	return fmt.Sprintf("%dB", b)
}

func uptime(secs float64) string {
	if secs <= 0 {
		return "-"
	}
	d := time.Duration(secs) * time.Second
	switch {
	case d >= 24*time.Hour:
		return fmt.Sprintf("%dd%dh", int(d.Hours())/24, int(d.Hours())%24)
	case d >= time.Hour:
		return fmt.Sprintf("%dh%dm", int(d.Hours()), int(d.Minutes())%60)
	}
	return fmt.Sprintf("%dm", int(d.Minutes()))
}
