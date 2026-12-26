package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/node"
	"github.com/zoctl/nothing/internal/server"
	"github.com/zoctl/nothing/internal/spec"
)

func TestDecodeKeys(t *testing.T) {
	for in, want := range map[string][]string{
		"jk":            {"j", "k"},
		"\x1b":          {"esc"},
		"\x1b[A\x1b[B":  {"up", "down"},
		"\x1bOH\x1b[6~": {"home", "pgdn"},
		"\r\x04\x7f\t":  {"enter", "ctrl-d", "backspace", "tab"},
		"é:":            {"é", ":"},
		"\x1bq":         {"esc", "q"},
		"\x1b[1;5C":     nil, // ctrl-right: nothing we use
	} {
		if got := decodeKeys([]byte(in)); !slices.Equal(got, want) {
			t.Errorf("decodeKeys(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestCleanLine(t *testing.T) {
	for in, want := range map[string]string{
		"plain":                      "plain",
		"\x1b[31mred\x1b[0m":         "red",
		"a\tb":                       "a       b",
		"10%\r50%\r100%\r":           "100%",
		"\x1b]0;title\x07after\x00!": "after!",
	} {
		if got := cleanLine(in); got != want {
			t.Errorf("cleanLine(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestFit(t *testing.T) {
	if got := fit("abc", 5); got != "abc  " {
		t.Errorf("fit pads: %q", got)
	}
	if got := fit("\x1b[1mabcdef\x1b[0m", 3); got != "\x1b[1mabc\x1b[0m" || visLen(got) != 3 {
		t.Errorf("fit cuts: %q", got)
	}
}

// uiCluster is a fake cluster: objects, usage and what was asked of it.
type uiCluster struct {
	mu    sync.Mutex
	objs  map[string][]*spec.Object
	asked []string
	noTop bool
}

func obj(kind, name, owner, specJSON, status string) *spec.Object {
	return &spec.Object{Meta: spec.Meta{Kind: kind, Name: name, Owner: owner, Created: time.Now().Add(-time.Hour)},
		Spec: json.RawMessage(specJSON), Status: json.RawMessage(status)}
}

func newCluster() *uiCluster {
	return &uiCluster{objs: map[string][]*spec.Object{
		spec.KindService: {obj(spec.KindService, "web", "", `{"replicas":2,"template":{"run":{"command":["web"]}}}`, `{"ready":1}`)},
		spec.KindNode: {
			obj(spec.KindNode, "n1", "", `{}`, `{"ready":true,"address":"http://10.0.0.1:4650","ip":"10.0.0.1","os":"linux","arch":"arm64"}`),
			obj(spec.KindNode, "n2", "", `{"unschedulable":true}`, `{"ready":true,"ip":"10.0.0.2","os":"linux","arch":"arm64"}`),
		},
		spec.KindInstance: {
			obj(spec.KindInstance, "web-0", "Service/web", `{"node":"n1","template":{"sidecars":[{"name":"proxy"}]}}`, `{"phase":"running","ready":true}`),
			obj(spec.KindInstance, "web-1", "Service/web", `{"node":"n2"}`, `{"phase":"pending"}`),
			obj(spec.KindInstance, "batch-0", "Job/batch", `{"node":"n2"}`, `{"phase":"succeeded"}`),
		},
	}}
}

func (cl *uiCluster) client() *api.Client {
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cl.mu.Lock()
		defer cl.mu.Unlock()
		cl.asked = append(cl.asked, r.Method+" "+r.URL.Path)
		path := r.URL.Path
		switch {
		case path == "/v1/top":
			if cl.noTop {
				http.NotFound(w, r)
				return
			}
			json.NewEncoder(w).Encode([]server.TopNode{{Node: "n1", Usage: &node.Usage{CPUs: 4, MemTotal: 8 << 30, MemUsed: 2 << 30,
				Instances: []node.InstanceUsage{{Name: "web-0", Memory: 64 << 20, Procs: 2}}}}})
		case path == "/v1/status":
			fmt.Fprint(w, `{"Leader":"http://10.0.0.1:4650","Peers":["a"]}`)
		case strings.HasPrefix(path, "/v1/objects/"):
			parts := strings.Split(strings.TrimPrefix(path, "/v1/objects/"), "/")
			w.Header().Set("X-Nothing-Index", "7")
			if r.Method != http.MethodGet {
				fmt.Fprint(w, `{}`)
				return
			}
			if len(parts) == 1 {
				json.NewEncoder(w).Encode(cl.objs[parts[0]])
				return
			}
			for _, o := range cl.objs[parts[0]] {
				if o.Name == parts[1] {
					json.NewEncoder(w).Encode(o)
					return
				}
			}
			http.NotFound(w, r)
		default:
			fmt.Fprint(w, `{"job":"nightly-1"}`)
		}
	})
	return &api.Client{Addrs: []string{"http://cluster"}, HTTP: &http.Client{Transport: handlerTransport{h}}}
}

// testUI is a ui on cl that does everything in place.
func testUI(t *testing.T, cl *uiCluster) (*ui, *[]*uiView) {
	t.Helper()
	u := newUI(context.Background(), cl.client())
	u.spawn = func(f func() any) { u.handle(f()) }
	var logs []*uiView
	u.openLogs = func(v *uiView) { logs = append(logs, v) }
	u.width, u.height = 110, 30
	for k, objs := range cl.objs {
		u.handle(listMsg{kind: k, objs: objs})
	}
	u.handle(fetchUsage(context.Background(), u.c))
	return u, &logs
}

func screen(t *testing.T, u *ui) string {
	t.Helper()
	lines := u.render()
	if len(lines) != u.height {
		t.Fatalf("%d lines on a %d-line screen", len(lines), u.height)
	}
	for i, l := range lines {
		if n := visLen(l); n != u.width {
			t.Fatalf("line %d is %d wide, not %d: %q", i, n, u.width, l)
		}
	}
	return strings.Join(lines, "\n")
}

func keys(u *ui, ks ...string) {
	for _, k := range ks {
		if k == "" {
			continue
		}
		if len(k) > 1 && !strings.Contains("enter esc up down pgup pgdn home end backspace tab ctrl-d ctrl-c", k) {
			for _, r := range k {
				u.key(string(r))
			}
			continue
		}
		u.key(k)
	}
}

func TestUIBrowse(t *testing.T) {
	cl := newCluster()
	u, logs := testUI(t, cl)
	u.root(spec.KindService, "")
	s := screen(t, u)
	for _, want := range []string{"services(all)[1]", "web", "1/2", "Leader:  n1 (1 server)", "Nodes:   2/2 ready", "mem 2.0G/8.0G", "<enter>  instances"} {
		if !strings.Contains(s, want) {
			t.Errorf("no %q on\n%s", want, s)
		}
	}

	// Enter goes into the service's instances, finished ones too.
	keys(u, "enter")
	s = screen(t, u)
	if !strings.Contains(s, "instances(Service/web)[2]") || !strings.Contains(s, "web-1") || strings.Contains(s, "batch-0") {
		t.Errorf("the service's instances:\n%s", s)
	}
	if !strings.Contains(s, "64M") || !strings.Contains(s, "<services> <instances>") {
		t.Errorf("no memory or crumbs:\n%s", s)
	}

	// A filter narrows it; Esc clears it, then goes back.
	keys(u, "/", "web-1", "enter")
	if s = screen(t, u); !strings.Contains(s, "[1]") || strings.Contains(s, "web-0") {
		t.Errorf("filtered:\n%s", s)
	}
	keys(u, "esc")
	if u.view().filter != "" || len(u.stack) != 2 {
		t.Errorf("esc: filter %q, %d views", u.view().filter, len(u.stack))
	}
	keys(u, "esc")
	if len(u.stack) != 1 || u.view().kind != spec.KindService {
		t.Fatalf("esc didn't go back")
	}

	// :inst lists every live instance; a shows finished ones too.
	keys(u, ":", "inst", "enter")
	if s = screen(t, u); !strings.Contains(s, "instances(all)[2] live") {
		t.Errorf(":inst:\n%s", s)
	}
	keys(u, "a")
	if s = screen(t, u); !strings.Contains(s, "batch-0") {
		t.Errorf("a:\n%s", s)
	}
	// Sorting by age then name keeps the selection on its object.
	keys(u, "G")
	sel := u.view().selName
	keys(u, "N")
	if _, rows := u.listRows(u.view()); rows[u.view().sel].obj.Name != sel || rows[0].obj.Name != "web-1" {
		t.Errorf("reversed by name: selected %s, first %s", rows[u.view().sel].obj.Name, rows[0].obj.Name)
	}

	// Logs: the instance and its runs; lines come in pieces.
	keys(u, "g", "l")
	if len(*logs) != 1 {
		t.Fatalf("logs opened %d times", len(*logs))
	}
	v := u.view()
	if v.inst != "web-1" || !slices.Equal(v.runs, []string{"main"}) {
		t.Errorf("logs of %s, runs %v", v.inst, v.runs)
	}
	u.handle(logMsg{id: v.id, data: []byte("hello\nwor")})
	u.handle(logMsg{id: v.id, data: []byte("ld\n\x1b[32mgreen\x1b[0m")})
	if s = screen(t, u); !strings.Contains(s, "world") || !strings.Contains(s, "green") || !strings.Contains(s, "logs web-1 (main) [follow]") {
		t.Errorf("logs:\n%s", s)
	}
	keys(u, "/", "wor", "enter")
	if v.top != 1 || v.follow {
		t.Errorf("search: top %d, follow %v", v.top, v.follow)
	}
	keys(u, "q")
	if len(u.stack) != 1 {
		t.Errorf("q didn't go back")
	}
	u.handle(logMsg{id: v.id, data: []byte("late\n")}) // a closed view's: dropped
}

func TestUIRollbackPins(t *testing.T) {
	cl := newCluster()
	o := cl.objs[spec.KindService][0]
	o.UID, o.Version, o.Generation = 7, 20, 4
	u, _ := testUI(t, cl)
	u.root(spec.KindService, "web")
	cl.asked = nil
	keys(u, "b", "n", "b")
	if s := screen(t, u); !strings.Contains(s, "Roll back Service/web g4 to g3 (v20)?") || len(cl.asked) != 0 {
		t.Fatalf("expected confirmation only: %v\n%s", cl.asked, s)
	}
	replacement := o.Clone()
	replacement.UID, replacement.Version, replacement.Generation = 25, 32, 2
	u.handle(listMsg{kind: o.Kind, objs: []*spec.Object{replacement}})
	keys(u, "y")
	if !slices.Equal(cl.asked, []string{"POST /v1/objects/Service/web/restore/7/20/3"}) {
		t.Fatal(cl.asked)
	}
	for _, change := range []func(*spec.Object){
		func(o *spec.Object) { o.Generation = 1 },
		func(o *spec.Object) { o.UID = 0 },
		func(o *spec.Object) { o.Version = 0 },
		func(o *spec.Object) { o.PreviewUntil = time.Now().Add(time.Hour) },
		func(o *spec.Object) { o.Owner = "Run/build" },
	} {
		bad := o.Clone()
		change(bad)
		u.handle(listMsg{kind: o.Kind, objs: []*spec.Object{bad}})
		keys(u, "b")
		if u.confirm != nil || len(cl.asked) != 1 {
			t.Fatal("offered an unchecked rollback")
		}
	}
}

func TestUIActions(t *testing.T) {
	cl := newCluster()
	u, logs := testUI(t, cl)
	u.root(spec.KindInstance, "web-0")

	// Delete asks first; anything but y says no.
	keys(u, "ctrl-d")
	if s := screen(t, u); !strings.Contains(s, "Delete Instance/web-0?") {
		t.Errorf("no question:\n%s", s)
	}
	keys(u, "n", "ctrl-d", "y")
	var deletes []string
	for _, a := range cl.asked {
		if strings.HasPrefix(a, "DELETE") {
			deletes = append(deletes, a)
		}
	}
	if !slices.Equal(deletes, []string{"DELETE /v1/objects/Instance/web-0"}) {
		t.Errorf("deletes: %v", deletes)
	}
	if s := screen(t, u); !strings.Contains(s, "Instance/web-0 deleted") {
		t.Errorf("no word of it:\n%s", s)
	}

	// Enter is the log; s takes the next run.
	keys(u, "enter")
	v := u.view()
	id := v.id
	keys(u, "s")
	if v.run != "proxy" || len(*logs) != 2 || v.id == id {
		t.Errorf("s: run %s, %d opens, id %d", v.run, len(*logs), v.id)
	}
	keys(u, "esc")

	// d is the YAML.
	keys(u, "d")
	if s := screen(t, u); !strings.Contains(s, "describe Instance/web-0") || !strings.Contains(s, "owner: Service/web") {
		t.Errorf("describe:\n%s", s)
	}

	// Nodes cordon at once; drain asks.
	keys(u, ":", "no", "tab", "enter", "j", "u", "r", "y")
	want := []string{"POST /v1/nodes/n2/spec", "POST /v1/nodes/n2/spec"}
	var posts []string
	for _, a := range cl.asked {
		if strings.HasPrefix(a, "POST /v1/nodes") {
			posts = append(posts, a)
		}
	}
	if !slices.Equal(posts, want) {
		t.Errorf("node actions: %v", posts)
	}
	if s := screen(t, u); !strings.Contains(s, "CPU%") || !strings.Contains(s, "MEM%") || !strings.Contains(s, "Node/n2 draining") {
		t.Errorf("nodes:\n%s", s)
	}

	// Enter on a node is its instances.
	keys(u, "k", "enter")
	if s := screen(t, u); !strings.Contains(s, "instances(node n1)") || !strings.Contains(s, "web-0") || strings.Contains(s, "web-1 ") {
		t.Errorf("node's instances:\n%s", s)
	}
	keys(u, ":", "nope", "enter")
	if !strings.Contains(u.flash, "no kind nope") || u.quit {
		t.Errorf("bad kind: %q", u.flash)
	}
	keys(u, ":", "q", "enter")
	if !u.quit {
		t.Error(":q didn't quit")
	}
}

func TestUISmall(t *testing.T) {
	u, _ := testUI(t, newCluster())
	u.root(spec.KindInstance, "")
	for i, size := range [][2]int{{40, 10}, {80, 17}, {200, 60}, {40, 10}, {80, 17}, {200, 60}} {
		u.width, u.height = size[0], size[1]
		u.color = i >= 3 // escapes take no room
		screen(t, u)
		u.push(&uiView{mode: modeText, title: "help", lines: helpLines})
		screen(t, u)
		keys(u, "w", "G")
		screen(t, u)
		u.pop()
	}
	u.width, u.height = 10, 3
	if got := u.render(); len(got) != 1 || !strings.Contains(got[0], "too") {
		t.Errorf("tiny: %q", got)
	}
}

func TestUIFetch(t *testing.T) {
	cl := newCluster()
	c := cl.client()
	ctx, cancel := context.WithCancel(context.Background())
	got := make(chan any, 1)
	go watchKind(ctx, c, spec.KindService, func(m any) {
		select {
		case got <- m:
		default:
		}
		cancel()
	})
	m := (<-got).(listMsg)
	if m.err != nil || len(m.objs) != 1 || m.objs[0].Name != "web" {
		t.Errorf("watch: %+v", m)
	}
	cl.noTop = true
	if u := fetchUsage(context.Background(), c); !u.noTop || u.err != nil || u.peers != 1 {
		t.Errorf("an old server: %+v", u)
	}
}
