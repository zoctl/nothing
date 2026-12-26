package server

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/node"
	"github.com/zoctl/nothing/internal/spec"
)

func TestRunWorkerClaim(t *testing.T) {
	network := &WorkerNetwork{CIDR: netip.MustParsePrefix("10.1.0.0/24"), Port: 4650, Template: Worker{WorkspaceOnly: true, CPU: 1000, Memory: 512, OS: "linux", Arch: "arm64", Runtimes: []string{"exec"}}}
	dir := t.TempDir()
	keys := dir + "/keys"
	replaceWorkerKeys(t, keys, "")
	const id = "10.0.0.1:4650"
	s, err := New(Config{ID: id, Peers: []string{id}, Dir: dir, Token: tok, Scheme: "https", HTTP: http.DefaultClient, WorkerNetwork: network, WorkerKeysFile: keys, Tick: 20 * time.Millisecond, RaftHeartbeat: 20 * time.Millisecond, RaftElection: 150 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	leader(t, map[string]*Server{id: s})
	h := s.Authenticated(s.Handler())
	const base = "https://example.com/v1/"
	const wf = `kind: Workflow
name: build
spec:
  workspace: true
  dedicatedWorker: true
  jobs:
    compile: {run: {exec: compile}}
`
	results(t, call(t, s, "POST", "/v1/apply", tok, wf))
	run := started(t, call(t, s, "POST", "/v1/workflows/build/run", tok, nil)).Run
	until := func(ok func() bool) {
		t.Helper()
		for end := time.Now().Add(5 * time.Second); time.Now().Before(end); {
			if ok() {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatal("timed out waiting for Run")
	}
	until(func() bool { return getRun(t, s, run).Status.Phase == spec.RunRunning })
	uid := getRun(t, s, run).UID
	pin := fmt.Sprintf("%s/%d", run, uid)
	var tokens, workers, paths [2]string
	var policy string
	for i := range workers {
		token, line, err := EnrollmentCredential(fmt.Sprintf("10.1.0.%d", 21+i), time.Hour, pin)
		if err != nil {
			t.Fatal(err)
		}
		tokens[i] = token
		workers[i] = strings.Fields(line)[0]
		paths[i] = base + "runs/" + pin + "/worker/" + workers[i]
		policy += line
	}
	replaceWorkerKeys(t, keys, policy)
	beat := func(i int) int {
		return serve(h, "POST", base+"nodes/"+workers[i]+"/heartbeat", tokens[i], node.Heartbeat{}).Code
	}
	if beat(0) != 403 || serve(h, "GET", paths[0], tok, nil).Code != 409 {
		t.Fatal("unclaimed worker admitted")
	}
	for _, bad := range []struct {
		path, token string
		body        any
		code        int
	}{
		{paths[0], RunToken(tok, "build"), nil, 401},
		{paths[0], tokens[0], nil, 403},
		{strings.TrimPrefix(paths[0], "https://example.com"), tok, nil, 403},
		{paths[0] + "?force=1", tok, nil, 400},
		{paths[0], tok, 1, 400},
		{strings.Replace(paths[0], "enrolled-10-1-", "enrolled-10-2-", 1), tok, nil, 400},
		{strings.Replace(paths[0], pin, fmt.Sprintf("%s/%d", run, uid+1), 1), tok, nil, 409},
	} {
		if rec := serve(h, "POST", bad.path, bad.token, bad.body); rec.Code != bad.code {
			t.Fatalf("bad claim %d want %d", rec.Code, bad.code)
		}
	}
	type result struct{ i, code int }
	ch := make(chan result, 2)
	for i := range workers {
		go func() { ch <- result{i, serve(h, "POST", paths[i], tok, nil).Code} }()
	}
	win, lose := <-ch, <-ch
	if win.code != 200 {
		win, lose = lose, win
	}
	if win.code != 200 || lose.code != 409 || getRun(t, s, run).Spec.Worker != workers[win.i] {
		t.Fatalf("competing claims: %+v %+v", win, lose)
	}
	if serve(h, "POST", paths[win.i], tok, nil).Code != 200 || serve(h, "GET", paths[lose.i], tok, nil).Code != 409 || beat(lose.i) != 403 || beat(win.i) != 200 {
		t.Fatal("incorrect worker access after claim")
	}
	until(func() bool { return getRun(t, s, run).Status.Node == workers[win.i] })
	check := func(phase string) {
		t.Helper()
		rec := serve(h, "GET", paths[win.i], tok, nil)
		var out RunWorker
		if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &out) != nil || out != (RunWorker{Run: pin, Worker: workers[win.i], Phase: phase}) {
			t.Fatalf("expected %s, got %d %+v", phase, rec.Code, out)
		}
	}
	check(spec.RunRunning)
	if serve(h, "POST", paths[lose.i]+"/abort", tok, nil).Code != 409 || serve(h, "POST", paths[win.i]+"/abort", tokens[win.i], nil).Code != 403 {
		t.Fatal("unauthorized abort")
	}
	check(spec.RunRunning)
	for range 2 {
		if serve(h, "POST", paths[win.i]+"/abort", tok, nil).Code != 200 || beat(win.i) != 403 || serve(h, "POST", paths[win.i], tok, nil).Code != 409 {
			t.Fatal("claim survived cancellation")
		}
		check(spec.RunCancelled)
	}
	// A Workflow can disappear without a change to the Run version.
	next := started(t, call(t, s, "POST", "/v1/workflows/build/run", tok, nil)).Run
	until(func() bool { return getRun(t, s, next).Status.Phase == spec.RunRunning })
	path := strings.Replace(paths[0], pin, fmt.Sprintf("%s/%d", next, getRun(t, s, next).UID), 1)
	s.beforeWrite = func() {
		s.beforeWrite = nil
		if serve(h, "DELETE", base+"objects/workflows/build", tok, nil).Code != 200 {
			t.Fatal("delete owner")
		}
	}
	if serve(h, "POST", path, tok, nil).Code != 409 || s.beforeWrite != nil || serve(h, "GET", paths[win.i], tok, nil).Code != 409 {
		t.Fatal("missing owner did not invalidate claim")
	}
}
