package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/server"
	"github.com/zoctl/nothing/internal/spec"
)

// nothing ui is a live view of the cluster to move around in, as k9s is
// for Kubernetes: a list of one kind, Enter to go into what's selected,
// Esc to come back. This file is its state, keys and drawing; ui_run.go
// talks to the terminal and the cluster.

type uiMode int

const (
	modeList uiMode = iota // objects of one kind
	modeText               // YAML, help
	modeLogs               // an instance's log, still coming
)

// uiView is one screen on the stack.
type uiView struct {
	id   int // matches answers to the view that asked
	mode uiMode

	// A list.
	kind    string
	scope   string                  // what match keeps, for the title
	match   func(*spec.Object) bool // nil keeps everything
	filter  string
	sortBy  string // name, age, cpu or mem
	rev     bool   // the other way round
	all     bool   // instances: finished ones too
	sel     int
	selName string
	top     int

	// Text and logs.
	title   string
	lines   []string
	partial []byte // logs: the line still coming
	xoff    int
	follow  bool // logs: stay at the end
	wrap    bool
	search  string
	err     string
	loading bool
	inst    string // logs: the instance
	run     string // and its run
	runs    []string
	ended   bool
	cancel  context.CancelFunc
}

// Messages back from the cluster, handled on the loop.
type (
	listMsg struct {
		kind string
		objs []*spec.Object
		err  error
	}
	usageMsg struct {
		usage  []server.TopNode
		leader string
		peers  int
		noTop  bool // the server is older than /v1/top
		err    error
	}
	textMsg struct {
		id    int
		lines []string
		err   error
	}
	logMsg struct {
		id   int
		data []byte
		end  bool
		err  error
	}
	flashMsg struct {
		text string
		err  error
	}
)

type uiPrompt struct {
	kind byte // ':' for a kind, '/' for a filter or search
	text string
}

type uiConfirm struct {
	question string
	act      func() any
}

type ui struct {
	ctx     context.Context
	c       *api.Client
	addr    string
	version string
	color   bool

	stack  []*uiView
	nextID int

	objs      map[string][]*spec.Object
	listErr   map[string]string
	loaded    map[string]bool
	hasCanary bool

	usage, prevUsage map[string]server.TopNode
	usageErr         string
	noTop            bool
	leader           string
	peers            int
	haveStatus       bool

	prompt  *uiPrompt
	confirm *uiConfirm
	flash   string
	flashOK bool
	flashAt time.Time

	width, height int
	bodyRows      int // rows the last screen had room for, for paging
	quit          bool

	// spawn runs f away from the loop and hands its answer back to it;
	// openLogs starts streaming v's log. Tests run both in place.
	spawn    func(f func() any)
	openLogs func(v *uiView)
	now      func() time.Time
}

func newUI(ctx context.Context, c *api.Client) *ui {
	return &ui{
		ctx: ctx, c: c, addr: strings.Join(c.Addrs, ","), version: version,
		objs: map[string][]*spec.Object{}, listErr: map[string]string{}, loaded: map[string]bool{},
		spawn: func(f func() any) {}, openLogs: func(*uiView) {}, now: time.Now,
		width: 120, height: 40,
	}
}

func (u *ui) view() *uiView { return u.stack[len(u.stack)-1] }

func (u *ui) newView(v *uiView) *uiView {
	u.nextID++
	v.id = u.nextID
	return v
}

func (u *ui) push(v *uiView) { u.stack = append(u.stack, u.newView(v)) }

func (u *ui) pop() {
	if len(u.stack) == 1 {
		return
	}
	v := u.view()
	if v.cancel != nil {
		v.cancel()
	}
	u.stack = u.stack[:len(u.stack)-1]
}

// root makes a list of kind the only view, as k9s's :kind does.
func (u *ui) root(kind, filter string) {
	for len(u.stack) > 1 {
		u.pop()
	}
	if len(u.stack) == 1 && u.stack[0].cancel != nil {
		u.stack[0].cancel()
	}
	u.stack = nil
	u.push(&uiView{mode: modeList, kind: kind, filter: filter, sortBy: "name"})
}

// Watch nodes for the header and Services for missing canaries on Routes.
func (u *ui) kinds() []string {
	ks := []string{spec.KindNode}
	for _, v := range u.stack {
		if v.mode == modeList && !slices.Contains(ks, v.kind) {
			ks = append(ks, v.kind)
		}
	}
	if u.hasCanary && slices.Contains(ks, spec.KindRoute) && !slices.Contains(ks, spec.KindService) {
		ks = append(ks, spec.KindService)
	}
	return ks
}

func (u *ui) say(text string, ok bool) {
	u.flash, u.flashOK, u.flashAt = text, ok, u.now()
}

// handle takes in an answer from the cluster.
func (u *ui) handle(m any) {
	switch m := m.(type) {
	case listMsg:
		if m.err != nil {
			u.listErr[m.kind] = m.err.Error()
			return
		}
		delete(u.listErr, m.kind)
		u.objs[m.kind] = m.objs
		u.loaded[m.kind] = true
		if m.kind == spec.KindRoute {
			u.hasCanary = slices.ContainsFunc(m.objs, func(o *spec.Object) bool {
				var r spec.RouteSpec
				return json.Unmarshal(o.Spec, &r) == nil && r.CanaryService != ""
			})
		}
	case usageMsg:
		if m.err != nil {
			u.usageErr = m.err.Error()
			return
		}
		u.usageErr, u.noTop, u.leader, u.peers, u.haveStatus = "", m.noTop, m.leader, m.peers, true
		u.prevUsage = u.usage
		u.usage = map[string]server.TopNode{}
		for _, tn := range m.usage {
			u.usage[tn.Node] = tn
		}
	case textMsg:
		if v := u.find(m.id); v != nil {
			v.loading = false
			v.lines = m.lines
			if m.err != nil {
				v.err = m.err.Error()
			}
		}
	case logMsg:
		v := u.find(m.id)
		if v == nil {
			return
		}
		v.loading = false
		v.appendLog(m.data)
		if m.end {
			v.ended = true
			if m.err != nil {
				v.err = m.err.Error()
			}
		}
	case flashMsg:
		if m.err != nil {
			u.say(m.err.Error(), false)
		} else {
			u.say(m.text, true)
		}
	}
}

func (u *ui) find(id int) *uiView {
	for _, v := range u.stack {
		if v.id == id {
			return v
		}
	}
	return nil
}

const maxLogLines = 20000

func (v *uiView) appendLog(p []byte) {
	if len(p) == 0 {
		return
	}
	v.partial = append(v.partial, p...)
	for {
		i := bytes.IndexByte(v.partial, '\n')
		if i < 0 {
			break
		}
		v.lines = append(v.lines, cleanLine(string(v.partial[:i])))
		v.partial = v.partial[i+1:]
	}
	v.partial = bytes.Clone(v.partial)
	if drop := len(v.lines) - maxLogLines; drop > 0 {
		v.lines = slices.Clone(v.lines[drop:])
		v.top = max(0, v.top-drop)
	}
}

// cleanLine makes a log line safe to draw: what's after its last carriage
// return, no escape sequences or control characters, tabs as spaces.
func cleanLine(s string) string {
	if i := strings.LastIndexByte(strings.TrimRight(s, "\r"), '\r'); i >= 0 {
		s = s[i+1:]
	}
	s = strings.ToValidUTF8(s, "?")
	var b strings.Builder
	col := 0
	for i := 0; i < len(s); {
		c := s[i]
		switch {
		case c == 0x1b:
			i = skipEscape(s, i)
			continue
		case c == '\t':
			n := 8 - col%8
			b.WriteString(strings.Repeat(" ", n))
			col += n
		case c < 0x20 || c == 0x7f:
		default:
			r, size := utf8.DecodeRuneInString(s[i:])
			b.WriteRune(r)
			col++
			i += size
			continue
		}
		i++
	}
	return b.String()
}

// skipEscape is the index after the escape sequence at s[i].
func skipEscape(s string, i int) int {
	if i+1 >= len(s) {
		return len(s)
	}
	switch s[i+1] {
	case '[': // CSI: parameters, then a final byte
		j := i + 2
		for j < len(s) && (s[j] < 0x40 || s[j] > 0x7e) {
			j++
		}
		return min(j+1, len(s))
	case ']': // OSC: to BEL or ESC \
		for j := i + 2; j < len(s); j++ {
			if s[j] == 0x07 {
				return j + 1
			}
			if s[j] == 0x1b && j+1 < len(s) && s[j+1] == '\\' {
				return j + 2
			}
		}
		return len(s)
	}
	return i + 2
}

// Keys.

func (u *ui) key(k string) {
	if u.confirm != nil {
		if k == "y" || k == "Y" {
			u.spawn(u.confirm.act)
		}
		u.confirm = nil
		return
	}
	if u.prompt != nil {
		u.promptKey(k)
		return
	}
	v := u.view()
	switch k {
	case "ctrl-c":
		u.quit = true
		return
	case ":":
		u.prompt = &uiPrompt{kind: ':'}
		return
	case "?":
		u.push(&uiView{mode: modeText, title: "help", lines: helpLines})
		return
	case "/":
		was := v.filter
		if v.mode != modeList {
			was = v.search
		}
		u.prompt = &uiPrompt{kind: '/', text: was}
		return
	case "esc":
		switch {
		case v.mode == modeList && v.filter != "":
			v.filter = ""
		case v.mode != modeList && v.search != "":
			v.search = ""
		default:
			u.pop()
		}
		return
	case "q":
		if len(u.stack) > 1 {
			u.pop()
		} else {
			u.quit = true
		}
		return
	}
	if v.mode == modeList {
		u.listKey(v, k)
	} else {
		u.textKey(v, k)
	}
}

var uiKindNames = []string{"instances", "services", "jobs", "schedules", "routes", "nodes", "pools", "configs", "secrets"}

// complete is the kind name text starts, for the : prompt.
func complete(text string) string {
	t := strings.ToLower(strings.TrimSpace(text))
	if t == "" || strings.Contains(t, " ") {
		return ""
	}
	for _, n := range uiKindNames {
		if strings.HasPrefix(n, t) {
			return n
		}
	}
	return ""
}

func (u *ui) promptKey(k string) {
	p := u.prompt
	v := u.view()
	set := func(text string) {
		p.text = text
		if p.kind == '/' && v.mode == modeList {
			v.filter = text // the list narrows as you type
		}
	}
	switch k {
	case "esc", "ctrl-c":
		if p.kind == '/' && v.mode == modeList {
			v.filter = ""
		}
		u.prompt = nil
	case "enter":
		u.prompt = nil
		if p.kind == '/' {
			if v.mode != modeList {
				v.search = p.text
				u.findNext(v, 0)
			}
			return
		}
		u.command(p.text)
	case "backspace":
		if r := []rune(p.text); len(r) > 0 {
			set(string(r[:len(r)-1]))
		}
	case "ctrl-u":
		set("")
	case "ctrl-w":
		t := strings.TrimRight(p.text, " ")
		set(t[:strings.LastIndexByte(t, ' ')+1])
	case "tab", "right":
		if p.kind == ':' {
			if c := complete(p.text); c != "" {
				set(c)
			}
		}
	default:
		if utf8.RuneCountInString(k) == 1 {
			set(p.text + k)
		}
	}
}

// command runs what was typed at the : prompt: a kind, and a filter.
func (u *ui) command(text string) {
	words := strings.Fields(text)
	if len(words) == 0 {
		return
	}
	switch words[0] {
	case "q", "q!", "quit", "exit":
		u.quit = true
		return
	case "help":
		u.push(&uiView{mode: modeText, title: "help", lines: helpLines})
		return
	}
	kind, ok := spec.KnownKind(words[0])
	if !ok {
		if c := complete(words[0]); c != "" {
			kind, ok = spec.KnownKind(c)
		}
	}
	if !ok {
		u.say("no kind "+words[0], false)
		return
	}
	u.root(kind, strings.Join(words[1:], " "))
}

func (u *ui) listKey(v *uiView, k string) {
	_, rows := u.listRows(v)
	move := func(to int) {
		v.sel = max(0, min(to, len(rows)-1))
		if v.sel < len(rows) {
			v.selName = rows[v.sel].obj.Name
		}
	}
	page := max(1, u.bodyRows)
	switch k {
	case "j", "down":
		move(v.sel + 1)
		return
	case "k", "up":
		move(v.sel - 1)
		return
	case "pgdn", "ctrl-f", " ":
		move(v.sel + page)
		return
	case "pgup", "ctrl-b":
		move(v.sel - page)
		return
	case "g", "home":
		move(0)
		return
	case "G", "end":
		move(len(rows) - 1)
		return
	case "N", "A", "C", "M":
		by := map[string]string{"N": "name", "A": "age", "C": "cpu", "M": "mem"}[k]
		if (by == "cpu" || by == "mem") && v.kind != spec.KindInstance && v.kind != spec.KindNode {
			return
		}
		if v.sortBy == by {
			v.rev = !v.rev
		} else {
			v.sortBy, v.rev = by, false
		}
		return
	case "a":
		if v.kind == spec.KindInstance {
			v.all = !v.all
		}
		return
	}
	if v.sel >= len(rows) {
		return
	}
	o := rows[v.sel].obj
	ref := o.Ref()
	switch k {
	case "enter":
		u.enter(v, o)
	case "d", "y":
		u.describe(o, false)
	case "l":
		if o.Kind == spec.KindInstance {
			u.logs(o)
		} else if o.Kind == spec.KindService || o.Kind == spec.KindJob {
			u.enter(v, o)
			u.say("pick an instance for its log", true)
		}
	case "x":
		if o.Kind == spec.KindSecret {
			u.describe(o, true)
		}
	case "ctrl-d":
		u.ask("Delete "+ref+"?", func() any {
			err := u.call(http.MethodDelete, "/v1/objects/"+url.PathEscape(o.Kind)+"/"+url.PathEscape(o.Name), nil, nil)
			return flashMsg{text: ref + " deleted", err: err}
		})
	case "b":
		if !slices.Contains(spec.Applied, o.Kind) || o.Kind == spec.KindSecret {
			return
		}
		if o.Owner != "" || !o.PreviewUntil.IsZero() || o.Generation < 2 {
			u.say("No previous user-applied spec for "+ref, false)
			return
		}
		// List replies can replace the selection while the prompt is open.
		path, err := api.RestorePath(o.Kind, o.Name, o.UID, o.Version, o.Generation-1)
		if err != nil {
			u.say(err.Error(), false)
			return
		}
		q := fmt.Sprintf("Roll back %s g%d to g%d (v%d)?", ref, o.Generation, o.Generation-1, o.Version)
		u.ask(q, func() any {
			var r server.ApplyResult
			err := u.call(http.MethodPost, path, nil, &r)
			return flashMsg{text: fmt.Sprintf("%s rolled back, now generation %d", ref, r.Generation), err: err}
		})
	case "t":
		if o.Kind == spec.KindSchedule {
			u.spawn(func() any {
				var r map[string]string
				err := u.call(http.MethodPost, "/v1/schedules/"+url.PathEscape(o.Name)+"/run", nil, &r)
				if r["run"] != "" {
					return flashMsg{text: "Run/" + r["run"] + " created", err: err}
				}
				return flashMsg{text: "Job/" + r["job"] + " created", err: err}
			})
		}
		if o.Kind == spec.KindWorkflow {
			u.spawn(func() any {
				var r server.RunStarted
				err := u.call(http.MethodPost, "/v1/workflows/"+url.PathEscape(o.Name)+"/run", nil, &r)
				return flashMsg{text: "Run/" + r.Run + " created", err: err}
			})
		}
	case "s":
		if o.Kind == spec.KindRun || o.Kind == spec.KindJob {
			path := "/v1/runs/" + url.PathEscape(o.Name) + "/cancel"
			if o.Kind == spec.KindJob {
				path = "/v1/jobs/" + url.PathEscape(o.Name) + "/cancel"
			}
			u.ask("Cancel "+ref+"? It stops and keeps its logs.", func() any {
				err := u.call(http.MethodPost, path, nil, nil)
				return flashMsg{text: ref + " cancelling", err: err}
			})
		}
	case "c", "u", "r":
		if o.Kind != spec.KindNode {
			return
		}
		ns, did := spec.NodeSpec{Unschedulable: true}, "cordoned"
		switch k {
		case "u":
			ns, did = spec.NodeSpec{}, "uncordoned"
		case "r":
			ns, did = spec.NodeSpec{Unschedulable: true, Drain: true}, "draining"
		}
		act := func() any {
			err := u.call(http.MethodPost, "/v1/nodes/"+url.PathEscape(o.Name)+"/spec", ns, nil)
			return flashMsg{text: ref + " " + did, err: err}
		}
		if k == "r" {
			u.ask("Drain "+ref+"? Its services' instances move off it.", act)
		} else {
			u.spawn(act)
		}
	}
}

func (u *ui) ask(q string, act func() any) { u.confirm = &uiConfirm{question: q, act: act} }

// call is one request for a key, bounded so a dead server can't hang it.
func (u *ui) call(method, path string, in, out any) error {
	ctx, cancel := context.WithTimeout(u.ctx, 15*time.Second)
	defer cancel()
	return u.c.Do(ctx, method, path, in, out)
}

// enter goes into o: a service's, job's, route's or node's instances, a
// schedule's jobs or runs, a workflow's runs, a run's jobs, an
// instance's log; the rest show their YAML.
func (u *ui) enter(v *uiView, o *spec.Object) {
	ref := o.Ref()
	owned := func(kind string) {
		u.push(&uiView{mode: modeList, kind: kind, scope: ref, sortBy: "name", all: true,
			match: func(x *spec.Object) bool { return x.Owner == ref }})
	}
	switch o.Kind {
	case spec.KindService, spec.KindJob:
		owned(spec.KindInstance)
	case spec.KindSchedule:
		var sc spec.ScheduleSpec
		json.Unmarshal(o.Spec, &sc)
		if sc.Workflow != "" {
			owned(spec.KindRun)
		} else {
			owned(spec.KindJob)
		}
	case spec.KindWorkflow:
		owned(spec.KindRun)
	case spec.KindRun:
		owned(spec.KindJob)
	case spec.KindNode:
		name := o.Name
		u.push(&uiView{mode: modeList, kind: spec.KindInstance, scope: "node " + name, sortBy: "name",
			match: func(x *spec.Object) bool {
				var s struct{ Node string }
				json.Unmarshal(x.Spec, &s)
				return s.Node == name
			}})
	case spec.KindRoute:
		route, err := spec.Decode[spec.RouteSpec, spec.RouteStatus](o)
		if err != nil {
			u.describe(o, false)
			return
		}
		r := route.Spec
		svc := spec.KindService + "/" + r.Service
		scope, canary := svc, ""
		if r.CanaryService != "" {
			canary = spec.KindService + "/" + r.CanaryService
			weight, _ := spec.CanaryTraffic(route)
			scope += fmt.Sprintf(" + %d%% %s", weight, canary)
		}
		u.push(&uiView{mode: modeList, kind: spec.KindInstance, scope: scope, sortBy: "name",
			match: func(x *spec.Object) bool {
				return x.Owner == svc || canary != "" && x.Owner == canary
			}})
	case spec.KindInstance:
		u.logs(o)
	default:
		u.describe(o, false)
	}
}

func (u *ui) describe(o *spec.Object, reveal bool) {
	ref := o.Ref()
	title := "describe " + ref
	path := "/v1/objects/" + url.PathEscape(o.Kind) + "/" + url.PathEscape(o.Name)
	if reveal {
		title, path = "reveal "+ref, path+"?reveal=1"
	}
	u.push(&uiView{mode: modeText, title: title, loading: true})
	id := u.view().id
	u.spawn(func() any {
		var got spec.Object
		if err := u.call(http.MethodGet, path, nil, &got); err != nil {
			return textMsg{id: id, err: err}
		}
		var v any = &got
		if reveal {
			var s spec.SecretSpec
			json.Unmarshal(got.Spec, &s)
			v = s.Data
		}
		var b bytes.Buffer
		if err := printYAML(&b, v); err != nil {
			return textMsg{id: id, err: err}
		}
		return textMsg{id: id, lines: strings.Split(strings.TrimRight(b.String(), "\n"), "\n")}
	})
}

func (u *ui) logs(o *spec.Object) {
	runs := []string{"main"}
	if in, err := spec.Decode[spec.InstanceSpec, spec.InstanceStatus](o); err == nil {
		for _, s := range in.Spec.Template.Sidecars {
			runs = append(runs, s.Name)
		}
	}
	u.push(&uiView{mode: modeLogs, inst: o.Name, run: "main", runs: runs, follow: true, loading: true})
	u.openLogs(u.view())
}

func (u *ui) textKey(v *uiView, k string) {
	lines := u.display(v, u.inner())
	page := max(1, u.bodyRows)
	last := max(0, len(lines)-page)
	if v.follow {
		v.top = last
	}
	scroll := func(to int) {
		v.top = max(0, min(to, last))
		if v.mode == modeLogs {
			v.follow = v.top >= last
		}
	}
	switch k {
	case "j", "down", "enter":
		scroll(v.top + 1)
	case "k", "up":
		scroll(v.top - 1)
	case "pgdn", "ctrl-f", " ":
		scroll(v.top + page)
	case "pgup", "ctrl-b":
		scroll(v.top - page)
	case "g", "home":
		scroll(0)
	case "G", "end":
		scroll(last)
		if v.mode == modeLogs {
			v.follow = true
		}
	case "left", "h":
		v.xoff = max(0, v.xoff-8)
	case "right", "l":
		if !v.wrap {
			v.xoff += 8
		}
	case "w":
		v.wrap = !v.wrap
		v.xoff = 0
		if !v.follow {
			v.top = 0
		}
	case "f":
		if v.mode == modeLogs {
			v.follow = !v.follow
		}
	case "s":
		if v.mode == modeLogs && len(v.runs) > 1 {
			i := slices.Index(v.runs, v.run)
			v.run = v.runs[(i+1)%len(v.runs)]
			if v.cancel != nil {
				v.cancel()
			}
			u.nextID++
			v.id = u.nextID
			v.lines, v.partial, v.top, v.err, v.ended, v.loading, v.follow = nil, nil, 0, "", false, true, true
			u.openLogs(v)
		}
	case "n":
		u.findNext(v, 1)
	case "N":
		u.findNext(v, -1)
	}
}

// findNext moves to the next line with the search in it, dir lines on
// from the top one (0 includes it); -1 goes back.
func (u *ui) findNext(v *uiView, dir int) {
	if v.search == "" {
		return
	}
	lines := u.display(v, u.inner())
	q := strings.ToLower(v.search)
	step := dir
	if step == 0 {
		step = 1
	}
	for i, n := v.top+dir, 0; n < len(lines); i, n = i+step, n+1 {
		i = (i%len(lines) + len(lines)) % len(lines)
		if strings.Contains(strings.ToLower(lines[i]), q) {
			v.top, v.follow = i, false
			return
		}
	}
	u.say("no "+v.search, false)
}

// display is v's lines as drawn w wide: with the log's unfinished line,
// and wrapped when v.wrap.
func (u *ui) display(v *uiView, w int) []string {
	lines := v.lines
	if len(v.partial) > 0 {
		lines = append(lines[:len(lines):len(lines)], cleanLine(string(v.partial)))
	}
	if !v.wrap || w <= 0 {
		return lines
	}
	var out []string
	for _, l := range lines {
		r := []rune(l)
		for len(r) > w {
			out = append(out, string(r[:w]))
			r = r[w:]
		}
		out = append(out, string(r))
	}
	return out
}

// Rows.

// uiRow is a list's line.
type uiRow struct {
	obj      *spec.Object
	cells    []string
	color    string
	cpu, mem float64 // for sorting; -1 unknown
}

// listRows is what v shows: its objects that match and pass the filter,
// with usage columns for instances and nodes, sorted. The selection
// follows its object.
func (u *ui) listRows(v *uiView) ([]string, []uiRow) {
	head, rows := u.allRows(v)
	if v.selName != "" {
		for i, r := range rows {
			if r.obj.Name == v.selName {
				v.sel = i
				break
			}
		}
	}
	v.sel = max(0, min(v.sel, len(rows)-1))
	if v.sel < len(rows) {
		v.selName = rows[v.sel].obj.Name
	}
	return head, rows
}

func (u *ui) allRows(v *uiView) ([]string, []uiRow) {
	var keep []*spec.Object
	for _, o := range u.objs[v.kind] {
		if v.match != nil && !v.match(o) {
			continue
		}
		if o.Kind == spec.KindInstance && !v.all {
			var st spec.InstanceStatus
			json.Unmarshal(o.Status, &st)
			if st.Terminal() {
				continue
			}
		}
		keep = append(keep, o)
	}
	var services map[string]bool
	if v.kind == spec.KindRoute && u.hasCanary && u.loaded[spec.KindService] && u.listErr[spec.KindService] == "" {
		services = serviceNames(u.objs[spec.KindService])
	}
	cells, err := rowsWithServices(v.kind, "NAME", keep, services)
	if err != nil || len(cells) != len(keep)+1 {
		cells = [][]string{{"NAME"}}
		for _, o := range keep {
			cells = append(cells, []string{o.Name})
		}
	}
	head := cells[0]
	rows := make([]uiRow, len(keep))
	for i, o := range keep {
		rows[i] = uiRow{obj: o, cells: cells[i+1], cpu: -1, mem: -1, color: rowColor(o)}
	}
	insert := func(at int, names []string, col func(i int) []string) {
		if at > len(head) {
			return
		}
		head = slices.Insert(slices.Clone(head), at, names...)
		for i := range rows {
			rows[i].cells = slices.Insert(slices.Clone(rows[i].cells), at, col(i)...)
		}
	}
	switch v.kind {
	case spec.KindInstance:
		snap := &topSnap{usage: u.usage}
		for _, o := range keep {
			in, _ := spec.Decode[spec.InstanceSpec, spec.InstanceStatus](o)
			if in == nil {
				in = &spec.Instance{Meta: o.Meta}
			}
			snap.instances = append(snap.instances, in)
		}
		use := snap.rows(&topSnap{usage: u.prevUsage})
		insert(5, []string{"CPU%", "MEM"}, func(i int) []string {
			r := use[i]
			if !r.seen {
				return []string{"-", "-"}
			}
			rows[i].mem = float64(r.mem)
			rows[i].cpu = r.cpu
			cpu := "-"
			if r.cpu >= 0 {
				cpu = fmt.Sprintf("%.1f", r.cpu)
			}
			return []string{cpu, human(r.mem)}
		})
	case spec.KindNode:
		insert(2, []string{"CPU%", "MEM%"}, func(i int) []string {
			tn := u.usage[keep[i].Name]
			if tn.Usage == nil {
				return []string{"-", "-"}
			}
			cpu, mem := "-", "-"
			if c := nodeCPU(tn.Usage, u.prevUsage[keep[i].Name].Usage); c >= 0 {
				rows[i].cpu = c * 100
				cpu = fmt.Sprintf("%.1f", c*100)
			}
			if tn.Usage.MemTotal > 0 {
				rows[i].mem = float64(tn.Usage.MemUsed) / float64(tn.Usage.MemTotal) * 100
				mem = fmt.Sprintf("%.0f", rows[i].mem)
			}
			return []string{cpu, mem}
		})
	}
	if v.filter != "" {
		q := strings.ToLower(v.filter)
		rows = slices.DeleteFunc(rows, func(r uiRow) bool {
			return !strings.Contains(strings.ToLower(strings.Join(r.cells, " ")), q)
		})
	}
	sort.SliceStable(rows, func(i, j int) bool {
		a, b := rows[i], rows[j]
		c := 0
		switch v.sortBy {
		case "age": // newest first
			c = b.obj.Created.Compare(a.obj.Created)
		case "cpu":
			c = cmp.Compare(b.cpu, a.cpu)
		case "mem":
			c = cmp.Compare(b.mem, a.mem)
		}
		if c == 0 {
			c = strings.Compare(a.obj.Name, b.obj.Name)
		}
		if v.rev {
			c = -c
		}
		return c < 0
	})
	return head, rows
}

// rowColor is a row's color from its object's state: red for failed or
// down, yellow for on its way, dim for done.
func rowColor(o *spec.Object) string {
	switch o.Kind {
	case spec.KindInstance:
		var s struct {
			Spec   struct{ Desired string }
			Status spec.InstanceStatus
		}
		json.Unmarshal(o.Spec, &s.Spec)
		json.Unmarshal(o.Status, &s.Status)
		switch {
		case s.Status.Phase == spec.PhaseFailed || s.Status.Phase == spec.PhaseLost:
			return ansiRed
		case s.Status.Terminal():
			return ansiDim
		case s.Spec.Desired == spec.DesiredStop, s.Status.Phase != spec.PhaseRunning, !s.Status.Ready:
			return ansiYellow
		}
	case spec.KindNode:
		n, err := spec.Decode[spec.NodeSpec, spec.NodeStatus](o)
		switch {
		case err != nil || !n.Status.Ready:
			return ansiRed
		case n.Spec.Unschedulable:
			return ansiYellow
		}
	case spec.KindService:
		s, err := spec.Decode[spec.ServiceSpec, spec.ServiceStatus](o)
		if err == nil && !s.Spec.Every && s.Status.Ready < s.Spec.ReplicaCount() {
			if s.Status.Ready == 0 {
				return ansiRed
			}
			return ansiYellow
		}
	case spec.KindJob:
		var st spec.JobStatus
		json.Unmarshal(o.Status, &st)
		switch st.Phase {
		case spec.PhaseFailed:
			return ansiRed
		case spec.PhaseSucceeded, spec.JobCancelled:
			return ansiDim
		}
	case spec.KindRun:
		var st spec.WorkflowRunStatus
		json.Unmarshal(o.Status, &st)
		switch st.Phase {
		case spec.RunFailed:
			return ansiRed
		case spec.RunSucceeded, spec.RunCancelled:
			return ansiDim
		}
	case spec.KindWorkflow:
		var st spec.WorkflowStatus
		json.Unmarshal(o.Status, &st)
		if st.LastPhase == spec.RunFailed {
			return ansiRed
		}
	case spec.KindPool:
		var st spec.PoolStatus
		json.Unmarshal(o.Status, &st)
		if st.Message != "" {
			return ansiYellow
		}
	}
	return ""
}

// Drawing.

func (u *ui) paint(code, s string) string {
	if !u.color || code == "" || s == "" {
		return s
	}
	return code + s + ansiReset
}

// inner is the width inside the box.
func (u *ui) inner() int { return max(1, u.width-2) }

type uiHint struct{ key, what string }

func (u *ui) hints() []uiHint {
	v := u.view()
	var h []uiHint
	if v.mode == modeList {
		enter := map[string]string{
			spec.KindService: "instances", spec.KindJob: "instances", spec.KindNode: "instances",
			spec.KindRoute: "instances", spec.KindSchedule: "jobs", spec.KindInstance: "logs",
			spec.KindWorkflow: "runs", spec.KindRun: "jobs",
		}[v.kind]
		if enter == "" {
			enter = "describe"
		}
		h = append(h, uiHint{"enter", enter}, uiHint{"d", "describe"})
		switch v.kind {
		case spec.KindInstance:
			what := "all"
			if v.all {
				what = "live only"
			}
			h = append(h, uiHint{"l", "logs"}, uiHint{"a", what})
		case spec.KindNode:
			h = append(h, uiHint{"c", "cordon"}, uiHint{"u", "uncordon"}, uiHint{"r", "drain"})
		case spec.KindSchedule, spec.KindWorkflow:
			h = append(h, uiHint{"t", "trigger"})
		case spec.KindRun, spec.KindJob:
			h = append(h, uiHint{"s", "cancel"})
		case spec.KindSecret:
			h = append(h, uiHint{"x", "reveal"})
		}
		if slices.Contains(spec.Applied, v.kind) && v.kind != spec.KindSecret {
			h = append(h, uiHint{"b", "rollback"})
		}
		h = append(h, uiHint{"ctrl-d", "delete"}, uiHint{"/", "filter"}, uiHint{":", "kind"})
		if v.kind == spec.KindInstance || v.kind == spec.KindNode {
			h = append(h, uiHint{"N A C M", "sort"})
		} else {
			h = append(h, uiHint{"N A", "sort"})
		}
	} else {
		h = append(h, uiHint{"/", "search"}, uiHint{"n N", "next, back"}, uiHint{"w", "wrap"}, uiHint{"← →", "scroll"})
		if v.mode == modeLogs {
			h = append(h, uiHint{"f", "follow"})
			if len(v.runs) > 1 {
				h = append(h, uiHint{"s", "next run"})
			}
		}
	}
	if len(u.stack) > 1 {
		h = append(h, uiHint{"esc", "back"})
	}
	return append(h, uiHint{"?", "help"}, uiHint{"q", "quit"})
}

// header is the cluster on the left and the keys on the right, rows
// lines high.
func (u *ui) header(rows int) []string {
	var nodes, ready int
	leader := u.leader
	for _, o := range u.objs[spec.KindNode] {
		n, err := spec.Decode[spec.NodeSpec, spec.NodeStatus](o)
		if err != nil {
			continue
		}
		nodes++
		if n.Status.Ready {
			ready++
		}
		if leader != "" && n.Status.Address == u.leader {
			leader = n.Name
		}
	}
	label := func(s string) string { return u.paint(ansiDim, pad(s, 9)) }
	var left []string
	left = append(left, label("Cluster:")+u.addr)
	switch {
	case !u.haveStatus && u.usageErr != "":
		left = append(left, label("Leader:")+u.paint(ansiRed, u.usageErr))
	case !u.haveStatus:
		left = append(left, label("Leader:")+"-")
	case leader == "":
		left = append(left, label("Leader:")+u.paint(ansiRed, "none"))
	default:
		left = append(left, label("Leader:")+fmt.Sprintf("%s (%s)", leader, plural(u.peers, "server")))
	}
	nl := fmt.Sprintf("%d/%d ready", ready, nodes)
	if ready < nodes {
		nl = u.paint(ansiYellow, nl)
	}
	left = append(left, label("Nodes:")+nl)
	var cpus int
	var busy, used, total float64
	known := false
	for name, tn := range u.usage {
		if tn.Usage == nil {
			continue
		}
		if c := nodeCPU(tn.Usage, u.prevUsage[name].Usage); c >= 0 {
			known = true
			busy += c * float64(tn.Usage.CPUs)
		}
		cpus += tn.Usage.CPUs
		used += float64(tn.Usage.MemUsed)
		total += float64(tn.Usage.MemTotal)
	}
	use := "-"
	switch {
	case u.noTop:
		use = u.paint(ansiDim, "the server has no /v1/top")
	case cpus > 0:
		cpu := "-"
		if known {
			cpu = fmt.Sprintf("%.0f%%", busy/float64(cpus)*100)
		}
		use = fmt.Sprintf("cpu %s of %d  mem %s/%s", cpu, cpus, human(uint64(used)), human(uint64(total)))
	}
	left = append(left, label("Usage:")+use)

	if rows == 1 {
		return []string{fmt.Sprintf("%s  %s  leader %s  nodes %d/%d  %s", badge("nothing", u.color), u.addr,
			dash(leader), ready, nodes, u.paint(ansiDim, "? help"))}
	}
	// The keys, in columns rows high.
	const leftW = 46
	hs := u.hints()
	var cols [][]string
	for i := 0; i < len(hs); i += rows {
		col := hs[i:min(i+rows, len(hs))]
		kw := 0
		for _, h := range col {
			kw = max(kw, utf8.RuneCountInString(h.key)+2)
		}
		ww := 0
		for _, h := range col {
			ww = max(ww, utf8.RuneCountInString(h.what))
		}
		var lines []string
		for _, h := range col {
			lines = append(lines, u.paint(ansiCyan+ansiBold, pad("<"+h.key+">", kw))+" "+u.paint(ansiDim, pad(h.what, ww)))
		}
		cols = append(cols, lines)
	}
	out := make([]string, rows)
	for r := range rows {
		l := ""
		if r < len(left) {
			l = left[r]
		}
		line := fit(l, leftW-2) + "  "
		for _, col := range cols {
			if r < len(col) {
				line += col[r] + "   "
			}
		}
		out[r] = line
	}
	return out
}

func (u *ui) title(v *uiView, count int) string {
	var t string
	switch v.mode {
	case modeList:
		scope := v.scope
		if scope == "" {
			scope = "all"
		}
		t = u.paint(ansiCyan+ansiBold, strings.ToLower(v.kind)+"s") + u.paint(ansiMagenta, "("+scope+")") +
			u.paint(ansiDim, fmt.Sprintf("[%d]", count))
		if v.kind == spec.KindInstance && !v.all {
			t += u.paint(ansiDim, " live")
		}
		if v.filter != "" {
			t += " " + u.paint(ansiYellow, "</"+v.filter+">")
		}
	case modeLogs:
		t = u.paint(ansiCyan+ansiBold, "logs ") + u.paint(ansiMagenta, v.inst+" ("+v.run+")")
		var flags []string
		if v.follow {
			flags = append(flags, "follow")
		}
		if v.wrap {
			flags = append(flags, "wrap")
		}
		if v.ended {
			flags = append(flags, "ended")
		}
		if len(flags) > 0 {
			t += u.paint(ansiDim, " ["+strings.Join(flags, ", ")+"]")
		}
	default:
		t = u.paint(ansiCyan+ansiBold, v.title)
		if v.wrap {
			t += u.paint(ansiDim, " [wrap]")
		}
	}
	if v.mode != modeList && v.search != "" {
		t += " " + u.paint(ansiYellow, "</"+v.search+">")
	}
	return " " + t + " "
}

// render draws the whole screen, u.height lines each u.width wide.
func (u *ui) render() []string {
	w, h := u.width, u.height
	if w < 30 || h < 8 {
		return []string{fit("too small", max(0, w))}
	}
	var lines []string
	headRows := 4
	if h < 18 {
		headRows = 1
	}
	for _, l := range u.header(headRows) {
		lines = append(lines, fit(l, w))
	}
	if p := u.prompt; p != nil {
		cursor := u.paint(ansiReverse, " ")
		if !u.color {
			cursor = "_"
		}
		line := u.paint(ansiBold, string(p.kind)) + p.text + cursor
		if c := complete(p.text); p.kind == ':' && c != "" {
			line += u.paint(ansiDim, c[len(strings.TrimSpace(p.text)):])
		}
		lines = append(lines, fit(line, w))
	}
	v := u.view()
	room := h - len(lines) - 3 // the box's edges and the bottom line
	iw := w - 2
	var body []string
	count := 0
	switch v.mode {
	case modeList:
		body, count = u.listBody(v, iw, room)
	default:
		body = u.textBody(v, iw, room)
	}
	if u.confirm != nil {
		body = u.dialog(body, iw)
	}
	edge := func(s string) string { return u.paint(ansiFaint, s) }
	lines = append(lines, edge("╭")+u.titled(u.title(v, count), iw)+edge("╮"))
	for _, b := range body {
		lines = append(lines, edge("│")+fit(b, iw)+edge("│"))
	}
	lines = append(lines, edge("╰"+strings.Repeat("─", iw)+"╯"))
	lines = append(lines, u.footer(w))
	return lines
}

// titled is the box's top edge, the title in the middle.
func (u *ui) titled(title string, w int) string {
	tw := visLen(title)
	if tw > w-2 {
		title = fit(title, w-2)
		tw = w - 2
	}
	l := (w - tw) / 2
	return u.paint(ansiFaint, strings.Repeat("─", l)) + title + u.paint(ansiFaint, strings.Repeat("─", w-tw-l))
}

func (u *ui) footer(w int) string {
	var crumbs []string
	for _, v := range u.stack {
		name := strings.ToLower(v.kind) + "s"
		switch v.mode {
		case modeLogs:
			name = "logs"
		case modeText:
			name, _, _ = strings.Cut(v.title, " ")
		}
		c := "<" + name + ">"
		switch {
		case !u.color:
		case v == u.view():
			c = badge(name, true)
		default:
			c = u.paint(ansiDim, name)
		}
		crumbs = append(crumbs, c)
	}
	left := strings.Join(crumbs, " ")
	if u.color {
		left = " " + strings.Join(crumbs, u.paint(ansiFaint, " › "))
	}
	right := ""
	if u.flash != "" && u.now().Sub(u.flashAt) < 5*time.Second {
		code := ansiGreen
		if !u.flashOK {
			code = ansiRed
		}
		right = u.paint(code, u.flash)
	} else if u.usageErr != "" && u.haveStatus {
		right = u.paint(ansiRed, "refresh failed: "+u.usageErr)
	}
	if right == "" {
		return fit(left, w)
	}
	rw := min(visLen(right), w/2)
	return fit(left, w-rw-1) + " " + fit(right, rw)
}

func (u *ui) listBody(v *uiView, w, room int) ([]string, int) {
	head, rows := u.listRows(v)
	var body []string
	if e := u.listErr[v.kind]; e != "" {
		body = append(body, u.paint(ansiRed, "refresh failed: "+e))
	}
	if !u.loaded[v.kind] {
		if len(body) == 0 {
			body = append(body, u.paint(ansiDim, "loading..."))
		}
		return pad2(body, room), 0
	}
	// Column widths, at most 40 but for the last.
	widths := make([]int, len(head))
	for k, c := range head {
		widths[k] = len(c) + 1
		for _, r := range rows {
			if k < len(r.cells) {
				widths[k] = min(max(widths[k], utf8.RuneCountInString(r.cells[k])), 40)
			}
		}
	}
	right := map[string]bool{"CPU%": true, "MEM": true, "MEM%": true, "RESTARTS": true, "TRIES": true, "GEN": true}
	format := func(cells []string, heading bool) string {
		var b strings.Builder
		b.WriteByte(' ')
		for k, c := range cells {
			if k > 0 {
				b.WriteString("  ")
			}
			if heading {
				switch {
				case v.sortBy == "name" && k == 0, v.sortBy == "age" && c == "AGE",
					v.sortBy == "cpu" && c == "CPU%", v.sortBy == "mem" && strings.HasPrefix(c, "MEM"):
					if v.rev {
						c += "↓"
					} else {
						c += "↑"
					}
				}
			}
			switch {
			case k == len(cells)-1:
				b.WriteString(c)
			case right[head[k]]:
				b.WriteString(strings.Repeat(" ", max(0, widths[k]-utf8.RuneCountInString(c))) + c)
			default:
				b.WriteString(pad(c, widths[k]))
			}
		}
		return b.String()
	}
	body = append(body, u.paint(ansiHead, fit(format(head, true), w)))
	n := room - len(body)
	u.bodyRows = max(1, n)
	if len(rows) == 0 {
		what := "no " + strings.ToLower(v.kind) + "s"
		if v.filter != "" {
			what += " match " + v.filter
		}
		body = append(body, u.paint(ansiDim, " "+what))
		return pad2(body, room), 0
	}
	// Keep the selection in sight.
	if v.sel < v.top {
		v.top = v.sel
	}
	if v.sel >= v.top+n {
		v.top = v.sel - n + 1
	}
	v.top = max(0, min(v.top, len(rows)-n))
	for i := v.top; i < len(rows) && i < v.top+n; i++ {
		line := fit(format(rows[i].cells, false), w)
		switch {
		case i == v.sel && !u.color:
			line = ansiReverse + line + ansiReset
		case i == v.sel:
			// A bar at the left edge and a lighter row; the row keeps
			// its state's color.
			_, rest, _ := strings.Cut(line, " ")
			line = ansiSel + ansiCyan + "▌" + ansiReset + ansiSel + rows[i].color + rest + ansiReset
		default:
			line = u.paint(rows[i].color, line)
		}
		body = append(body, line)
	}
	return pad2(body, room), len(rows)
}

func (u *ui) textBody(v *uiView, w, room int) []string {
	var body []string
	if v.err != "" {
		body = append(body, u.paint(ansiRed, v.err))
	}
	n := max(1, room-len(body))
	u.bodyRows = n
	lines := u.display(v, w)
	if v.loading && len(lines) == 0 {
		return pad2(append(body, u.paint(ansiDim, "loading...")), room)
	}
	last := max(0, len(lines)-n)
	if v.follow {
		v.top = last
	}
	v.top = max(0, min(v.top, last))
	for i := v.top; i < len(lines) && i < v.top+n; i++ {
		l := lines[i]
		if !v.wrap && v.xoff > 0 {
			r := []rune(l)
			l = string(r[min(v.xoff, len(r)):])
		}
		body = append(body, u.highlight(l, v.search))
	}
	if len(lines) == 0 && v.mode == modeLogs {
		msg := "no log yet"
		if v.ended {
			msg = "no log"
		}
		body = append(body, u.paint(ansiDim, msg))
	}
	return pad2(body, room)
}

// highlight marks each q in s, any case.
func (u *ui) highlight(s, q string) string {
	if q == "" {
		return s
	}
	ls, lq := strings.ToLower(s), strings.ToLower(q)
	if len(ls) != len(s) { // case changed the length: leave it be
		return s
	}
	var b strings.Builder
	for {
		i := strings.Index(ls, lq)
		if i < 0 {
			b.WriteString(s)
			return b.String()
		}
		b.WriteString(s[:i])
		b.WriteString(ansiMatch + s[i:i+len(q)] + ansiReset)
		s, ls = s[i+len(q):], ls[i+len(q):]
	}
}

// dialog draws the confirm box over the middle of body.
func (u *ui) dialog(body []string, w int) []string {
	q := u.confirm.question
	bw := min(w-2, max(utf8.RuneCountInString(q)+4, 30))
	in := bw - 2
	box := []string{
		"╭" + strings.Repeat("─", in) + "╮",
		"│" + fit(" "+q, in) + "│",
		"│" + strings.Repeat(" ", in) + "│",
		"│" + fit(" "+u.paint(ansiBold, "y")+" yes   "+u.paint(ansiBold, "any other key")+" no", in) + "│",
		"╰" + strings.Repeat("─", in) + "╯",
	}
	at := max(0, len(body)/2-len(box)/2)
	lpad := strings.Repeat(" ", max(0, (w-bw)/2))
	out := slices.Clone(body)
	for i, l := range box {
		if at+i < len(out) {
			out[at+i] = lpad + u.paint(ansiYellow, l)
		}
	}
	return out
}

// pad2 makes lines n long.
func pad2(lines []string, n int) []string {
	for len(lines) < n {
		lines = append(lines, "")
	}
	return lines[:max(0, n)]
}

// visLen is how many characters s shows, not counting escapes.
func visLen(s string) int {
	n := 0
	for i := 0; i < len(s); {
		if s[i] == 0x1b {
			i = skipEscape(s, i)
			continue
		}
		_, size := utf8.DecodeRuneInString(s[i:])
		n++
		i += size
	}
	return n
}

// fit cuts s to w characters or fills it with spaces to w, keeping its
// escapes; one cut short of its end gets a reset.
func fit(s string, w int) string {
	var b strings.Builder
	n, esc := 0, false
	for i := 0; i < len(s); {
		if s[i] == 0x1b {
			j := skipEscape(s, i)
			b.WriteString(s[i:j])
			esc = true
			i = j
			continue
		}
		if n == w {
			break
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		if r < 0x20 || r == 0x7f {
			r = ' ' // a newline in an error would break the screen
		}
		b.WriteRune(r)
		n++
		i += size
	}
	if esc {
		b.WriteString(ansiReset)
	}
	if n < w {
		b.WriteString(strings.Repeat(" ", w-n))
	}
	return b.String()
}

var helpLines = strings.Split(`Everywhere
  :KIND [FILTER]   list a kind: instances, services, jobs, schedules, routes,
                   nodes, pools, configs, secrets (svc, inst work; tab completes)
  ?                this help
  esc              clear the filter or search, or go back
  q                go back; quit from the first list
  ctrl-c, :q       quit

Lists
  j k, up down     move
  pgup pgdn, g G   a page, the top, the end
  /                filter rows as you type; esc clears it
  enter            go in: a service's, job's, route's or node's instances,
                   a schedule's jobs, an instance's log; the rest show YAML
  d, y             describe: the object as YAML, with its history
  l                an instance's log
  a                instances: show finished ones too, or not
  N A C M          sort by name, age (newest first), CPU or memory; again reverses
  ctrl-d           delete (asks first); an instance's owner makes another
  b                roll back this version to the preceding spec (asks first)
  c u r            nodes: cordon, uncordon, drain (drain asks first)
  t                schedules: run the job now
  x                secrets: reveal the values

YAML and logs
  j k, pgup pgdn   scroll; g G the top and the end
  left right       scroll sideways
  w                wrap long lines
  /, n N           search, next, back
  f                logs: follow the end, or stay put
  s                logs: the next run (main, then each sidecar)

CPU and memory come from /v1/top every -d (2s); CPU needs two looks, so
it shows - at first. Lists change as soon as the cluster does.`, "\n")
