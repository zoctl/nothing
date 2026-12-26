package node

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

// Only direct cgroup placement and the user change are simulated. The
// runner, process group, pipe, exec, reaping, restart and stop are real.
type handoffRuntime struct{ execRuntime }

func (handoffRuntime) Start(l *launch) (*handle, error) {
	if !l.transfer || l.Cgroup == nil {
		return nil, errors.New("not transferable")
	}
	cmd := exec.Command(l.Args[0], l.Args[1:]...)
	cmd.Dir, cmd.Stdin = l.Dir, os.Stdin
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	return startChild(cmd, l)
}

func handoffAgent(t *testing.T, dir string, w *Watch) *Agent {
	t.Helper()
	a := upgradeAgent(t, http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.URL.RequestURI() != watchPath+"&index=0&bootstrap=1" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
		}
		json.NewEncoder(rw).Encode(w)
	}))
	a.cfg.DataDir = dir
	a.cfg.Address = "n1:4650"
	a.cfg.UpgradeIdle = nil
	a.cfg.RequireEmptyCgroup = true
	a.cfg.Handoff = &Handoff{Service: "app", proc: filepath.Join(dir, "proc")}
	a.rts[spec.RuntimeExec] = handoffRuntime{}
	a.cg = &cgroups{mount: filepath.Join(dir, "cg"), base: "/n1"}
	return a
}

func handoffFile(t *testing.T, path, value string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(value), 0600); err != nil {
		t.Fatal(err)
	}
}

func handoffAssignment() (*spec.Node, *spec.Instance) {
	n := &spec.Node{Meta: spec.Meta{Kind: spec.KindNode, Name: "n1", UID: 1, Version: 2}, Spec: spec.NodeSpec{Unschedulable: true}, Status: spec.NodeStatus{Address: "n1:4650", Ready: true, Runtimes: []string{spec.RuntimeExec}}}
	in := protectedService()
	in.Spec.Template = spec.Template{Run: spec.Run{User: "worker", Exec: "/bin/sh", Args: []string{"-c", `trap 'echo after:$$ >&2; exit 17' USR1; echo before:$$; read x`}}}
	return n, in
}

func TestHandoffLogRotation(t *testing.T) {
	dir := t.TempDir()
	current, old := filepath.Join(dir, ".logs"), filepath.Join(dir, "old")
	if err := os.Mkdir(current, 0700); err != nil {
		t.Fatal(err)
	}
	log, err := handoffLog(dir, 3, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	log.Write([]byte("one"))
	if err := os.Rename(current, old); err != nil {
		t.Fatal(err)
	}
	handoffFile(t, filepath.Join(current, "main.log"), "replacement")
	if checkLogDir(dir, log.identity) == nil {
		t.Fatal("accepted replacement")
	}
	if other, err := handoffLog(dir, 3, &log.identity); err == nil {
		other.Close()
		t.Fatal("reopened replacement")
	}
	log.Write([]byte("two"))
	for file, want := range map[string]string{filepath.Join(old, "main.log.1"): "one", filepath.Join(old, "main.log"): "two", filepath.Join(current, "main.log"): "replacement"} {
		if got, err := os.ReadFile(file); err != nil || string(got) != want {
			t.Fatalf("%s: got %q, %v", file, got, err)
		}
	}
}

type blockedLog struct {
	writing, release chan struct{}
	data             strings.Builder
}

func (w *blockedLog) Write(b []byte) (int, error) {
	if w.data.Len() == 0 {
		close(w.writing)
		<-w.release
	}
	return w.data.Write(b)
}

func TestHandoffBlockedLog(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()
	log := &blockedLog{writing: make(chan struct{}), release: make(chan struct{})}
	o := childOutput{pipe: r, log: log}
	o.copyLogs()
	if _, err := w.WriteString("before"); err != nil {
		t.Fatal(err)
	}
	<-log.writing
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err = o.handoff(ctx, func(int) error { t.Error("exec while blocked"); return nil })
	close(log.release)
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := w.WriteString("after"); err != nil {
		t.Fatal(err)
	}
	w.Close()
	o.mu.Lock()
	defer o.mu.Unlock()
	if err := <-o.done; err != nil || log.data.String() != "beforeafter" {
		t.Fatalf("log %q, %v", log.data.String(), err)
	}
}

func TestHandoffView(t *testing.T) {
	n, in := handoffAssignment()
	now := time.Now()
	in.Status = spec.InstanceStatus{Phase: spec.PhaseRunning, Started: now, Ready: true, Tasks: map[string]spec.TaskStatus{"main": {Started: now, State: "running"}}}
	w := Watch{Index: 10, Objects: []*spec.Object{n.Object(), in.Object()}}
	a := handoffAgent(t, t.TempDir(), &w)
	if _, err := a.handoffView(t.Context(), 10); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*spec.Node, *spec.Instance){
		func(n *spec.Node, _ *spec.Instance) { n.Spec.Unschedulable = false },
		func(n *spec.Node, _ *spec.Instance) { n.Spec.Drain = true },
		func(n *spec.Node, _ *spec.Instance) { n.Status.Ready = false },
		func(_ *spec.Node, i *spec.Instance) { i.Status.Ready = false },
		func(_ *spec.Node, i *spec.Instance) { i.Spec.Desired = spec.DesiredStop },
		func(_ *spec.Node, i *spec.Instance) { i.Owner = "Service/other" },
		func(_ *spec.Node, i *spec.Instance) { i.Spec.Template.Run.User = "" },
		func(_ *spec.Node, i *spec.Instance) { i.Spec.Template.Run.Image = "example" },
		func(_ *spec.Node, i *spec.Instance) { i.Spec.Template.Run.Exec = "${config.app.command}" },
		func(_ *spec.Node, i *spec.Instance) { i.Spec.Template.Offline = true },
		func(_ *spec.Node, i *spec.Instance) { i.Spec.Template.Partition = &spec.PartitionPolicy{} },
		func(_ *spec.Node, i *spec.Instance) { i.Spec.Template.Sidecars = []spec.Sidecar{{}} },
	} {
		node, instance := *n, *in
		change(&node, &instance)
		w.Objects = []*spec.Object{node.Object(), instance.Object()}
		if _, err := a.handoffView(t.Context(), 10); err == nil {
			t.Fatal("accepted incompatible assignment or node")
		}
	}
	w.Objects = []*spec.Object{n.Object(), in.Object(), in.Object()}
	if _, err := a.handoffView(t.Context(), 10); err == nil {
		t.Fatal("accepted second assignment")
	}
}

func handoffTaskPID(t *testing.T, a *Agent, attached bool) string {
	pid := strconv.Itoa(a.running()[0].pid)
	if !attached {
		return pid
	}
	for i, p := range []string{pid, "999999"} {
		handoffFile(t, filepath.Join(a.cfg.Handoff.proc, p, "stat"), p+" (name ) with spaces) S "+strings.Repeat("0 ", 18)+strconv.Itoa(i+1))
	}
	return "999999"
}

func TestMultiHandoff(t *testing.T) {
	t.Setenv("NOTHING_TEST_PEERS", "1")
	TestChildHandoff(t)
}
func TestChildHandoff(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	args := []string{exe, "-test.run=^TestChildHandoff$"}
	real := os.Getenv("NOTHING_TEST_HANDOFF_CGROUP") == "1"
	dir := os.Getenv("NOTHING_TEST_CHILD_DIR")
	if dir == "" {
		ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, exe, args[1:]...)
		dir = t.TempDir()
		if real {
			if runtime.GOOS != "linux" || os.Geteuid() != 0 {
				t.Fatal("requires a disposable Linux VM as root")
			}
			dir, err = os.MkdirTemp("", "handoff-")
			if err != nil {
				t.Fatal(err)
			}
			defer os.RemoveAll(dir)
			if err := os.Chmod(dir, 0711); err != nil {
				t.Fatal(err)
			}
			cg, err := os.MkdirTemp("/sys/fs/cgroup", "handoff-")
			if err != nil {
				t.Fatal(err)
			}
			defer removeCgroup(cg)
			cmd.Env = append(os.Environ(), "NOTHING_TEST_CHILD_GROUP="+filepath.Base(cg))
		} else {
			cmd.Env = os.Environ()
		}
		cmd.Env = append(cmd.Env, "NOTHING_TEST_CHILD_DIR="+dir)
		// EOF also frees the child if either helper dies.
		stdin, err := cmd.StdinPipe()
		if err != nil {
			t.Fatal(err)
		}
		defer stdin.Close()
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("helper: %v: %s", err, out)
		}
		return
	}
	ctx, cancel := context.WithCancel(t.Context())
	n, in := handoffAssignment()
	attached := os.Getenv("NOTHING_TEST_CHILD_CTR") == "1"
	if attached {
		n.Status.Runtimes = []string{spec.RuntimeContainerd}
		in.Spec.Template.Run = attachedRun()
	}
	if real {
		// Production exec has no stdin. Block in a shell builtin without
		// leaving another process in the leaf during either inspection.
		in.Spec.Template.Run.User = "nobody"
		in.Spec.Template.Run.Args[1] = `test -p wait || mkfifo wait || exit 1; exec 3<>wait; trap 'echo after:$$ >&2; exit 17' USR1; echo before:$$; read x <&3`
	}
	w := Watch{Index: 10, Objects: []*spec.Object{n.Object(), in.Object()}}
	a := handoffAgent(t, dir, &w)
	var peers []*spec.Instance
	if os.Getenv("NOTHING_TEST_PEERS") == "1" {
		a.cfg.Handoff.Service = "app,web"
		for i, name := range []string{"app-1", "web-0"} {
			p := *in
			p.Name = name
			if i == 1 {
				p.Owner = "Service/web"
			}
			peers = append(peers, &p)
			w.Objects = append(w.Objects, p.Object())
		}
	}
	if attached {
		c := fakeAttached(t, dir)
		a.cfg.Runtimes = []Runtime{c}
		a.rts = map[string]Runtime{spec.RuntimeContainerd: c}
	}
	defer func() { cancel(); a.wg.Wait() }()
	if real {
		group := os.Getenv("NOTHING_TEST_CHILD_GROUP")
		if !strings.HasPrefix(group, "handoff-") || filepath.Base(group) != group {
			t.Fatal("expected temporary cgroup")
		}
		a.cfg.Handoff.proc = ""
		a.rts[spec.RuntimeExec] = execRuntime{}
		a.cg = &cgroups{mount: "/sys/fs/cgroup", base: "/" + group}
		if err := os.MkdirAll(filepath.Join(dir, "instances"), 0711); err != nil {
			t.Fatal(err)
		}
	}
	if data := os.Getenv("NOTHING_TEST_TRANSFER"); data != "" {
		var x Transfer
		if err := json.Unmarshal([]byte(data), &x); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal([]byte(os.Getenv("NOTHING_TEST_VIEW")), &w); err != nil {
			t.Fatal(err)
		}
		x.FD, err = strconv.Atoi(os.Getenv("NOTHING_TEST_FD"))
		if err != nil {
			t.Fatal(err)
		}
		if len(peers) > 0 {
			if len(x.Peers) != len(peers) {
				t.Fatal("missing children")
			}
			var fds []int
			if err := json.Unmarshal([]byte(os.Getenv("NOTHING_TEST_PEER_FDS")), &fds); err != nil || len(fds) != len(peers) {
				t.Fatal("bad peer descriptors", err)
			}
			for i, fd := range fds {
				x.Peers[i].FD = fd
			}
		}
		regular, err := os.Open(exe)
		if err != nil {
			t.Fatal(err)
		}
		defer regular.Close()
		dup, err := syscall.Dup(int(regular.Fd()))
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := inheritedChild(x.PID, dup); err == nil {
			t.Fatal("accepted regular file as output pipe")
		}
		for _, change := range []func(*Transfer){
			func(v *Transfer) { v.Index++ },
			func(v *Transfer) { v.NodeUID++ },
			func(v *Transfer) { v.Instance[0]++ },
			func(v *Transfer) { v.Log.Inode++ },
			func(v *Transfer) { v.Launch[0]++ },
			func(v *Transfer) { v.Container.Started++ },
			func(v *Transfer) { v.Container.ClientStarted++ },
			func(v *Transfer) { v.Container.PID++ },
			func(v *Transfer) { v.Container.Namespace = "other" },
			func(v *Transfer) { v.Container.ID += "x" },
		} {
			bad := x
			change(&bad)
			if a.adopt(ctx, ctx, &bad) == nil || len(a.runners) != 0 {
				t.Fatal("accepted changed state")
			}
		}
		if len(peers) > 0 {
			// An invalid last member must not publish the first two.
			bad := x
			bad.Peers = append([]Transfer(nil), x.Peers...)
			bad.Peers[1].Launch[0]++
			bad.FD, err = syscall.Dup(x.FD)
			if err != nil {
				t.Fatal(err)
			}
			bad.Peers[0].FD, err = syscall.Dup(x.Peers[0].FD)
			if err != nil {
				t.Fatal(err)
			}
			if err := a.adopt(ctx, ctx, &bad); err == nil || !strings.Contains(err.Error(), "launch changed") || len(a.runners) != 0 {
				t.Fatal("partial adoption", err)
			}
			w.Objects[1], w.Objects[3] = w.Objects[3], w.Objects[1]
		}
		if err := a.adopt(ctx, ctx, &x); err != nil {
			t.Fatal(err)
		}
		a.sync(ctx, w.Objects)
		a.mu.Lock()
		r := a.runners[in.Name]
		a.mu.Unlock()
		r.mu.Lock()
		tk := r.tasks["main"]
		ready := r.status.Ready && r.status.Restarts == 0
		r.mu.Unlock()
		tk.mu.Lock()
		h := tk.h
		tk.mu.Unlock()
		if h == nil || h.cmd.Process.Pid != x.PID || !ready {
			t.Fatal("replaced live task")
		}
		if attached {
			a.imgMu.Lock()
			held := a.imgUse[imageKey(tk.rt, tk.run.Image)]
			a.imgMu.Unlock()
			if held != 1 || h.attached == nil || h.attached.id != x.Container.ID {
				t.Fatal("lost image or attached handle")
			}
		}
		if err := h.signal(syscall.SIGUSR1); err != nil {
			t.Fatal(err)
		}
		waitFor(t, "resumed child exit", func() bool {
			a.mu.Lock()
			defer a.mu.Unlock()
			s := a.dirty[in.Name].Status
			return !s.Ready && s.Restarts == 1 && s.Tasks["main"].ExitCode == 17
		})
		waitFor(t, "one new launch", func() bool { return strings.Count(readLog(t, a, in.Name, "main"), "before:") == 2 })
		for i, p := range peers {
			a.mu.Lock()
			other := a.runners[p.Name]
			a.mu.Unlock()
			other.mu.Lock()
			ready := other.status.Ready && other.status.Restarts == 0
			task := other.tasks["main"]
			other.mu.Unlock()
			task.mu.Lock()
			h := task.h
			task.mu.Unlock()
			want := x.Peers[i].PID
			if !ready || h == nil || h.cmd.Process.Pid != want {
				t.Fatal("replaced peer", p.Name)
			}
			if err := h.signal(syscall.SIGUSR1); err != nil {
				t.Fatal(err)
			}
			waitFor(t, "peer log", func() bool {
				return strings.HasPrefix(readLog(t, a, p.Name, "main"), fmt.Sprintf("before:%d\nafter:%d\nbefore:", want, want))
			})
			other.stop("test stop")
			<-other.done
		}
		r.stop("test stop")
		<-r.done
		got := readLog(t, a, in.Name, "main")
		if !strings.HasPrefix(got, fmt.Sprintf("before:%d\nafter:%d\nbefore:", x.PID, x.PID)) || r.status.Phase != spec.PhaseStopped || r.status.Restarts != 1 {
			t.Fatalf("log %q phase %s restarts %d", got, r.status.Phase, r.status.Restarts)
		}
		if attached {
			calls, _ := os.ReadFile(filepath.Join(dir, "calls"))
			if !strings.Contains(string(calls), "tasks kill -s SIGUSR1 "+x.Container.ID+"\n") || !strings.Contains(string(calls), "containers rm "+x.Container.ID+"\n") || strings.Count(string(calls), "run --rm ") != 2 {
				t.Fatalf("unexpected ctr calls: %s", calls)
			}
		}
		return
	}
	base := filepath.Join(a.cg.mount, a.cg.base)
	if !real {
		handoffFile(t, filepath.Join(base, "cgroup.procs"), "")
	}
	a.sync(ctx, w.Objects)
	waitFor(t, "running", func() bool {
		a.mu.Lock()
		defer a.mu.Unlock()
		in.Status = a.dirty[in.Name].Status
		return in.Status.Ready && in.Status.Tasks["main"].State == "running" && strings.HasPrefix(readLog(t, a, in.Name, "main"), "before:")
	})
	in.Version++
	w.Objects[1] = in.Object()
	for i, p := range peers {
		waitFor(t, "ready peer", func() bool {
			a.mu.Lock()
			defer a.mu.Unlock()
			p.Status = a.dirty[p.Name].Status
			return p.Status.Ready && strings.HasPrefix(readLog(t, a, p.Name, "main"), "before:")
		})
		p.Version++
		w.Objects[2+i] = p.Object()
	}
	a.sync(ctx, w.Objects)
	a.cfg.Handoff.Replace = func(context.Context, Transfer) error { t.Fatal("unexpected exec"); return nil }
	if a.handoff(ctx, 10) == nil {
		t.Fatal("transferred with pending report")
	}
	a.mu.Lock()
	clear(a.dirty)
	a.mu.Unlock()
	if !real {
		var pid string
		for _, proc := range a.running() {
			if proc.instance == in.Name {
				pid = strconv.Itoa(proc.pid)
				continue
			}
			group := filepath.Join(base, proc.instance)
			handoffFile(t, filepath.Join(a.cfg.Handoff.proc, strconv.Itoa(proc.pid), "cgroup"), "0::/n1/"+proc.instance+"/"+proc.id+"\n")
			handoffFile(t, filepath.Join(group, "cgroup.procs"), "")
			handoffFile(t, filepath.Join(group, "cgroup.kill"), "")
			handoffFile(t, filepath.Join(group, proc.id, "cgroup.kill"), "")
			handoffFile(t, filepath.Join(group, proc.id, "cgroup.procs"), strconv.Itoa(proc.pid)+"\n")
		}
		if attached {
			pid = handoffTaskPID(t, a, true)
		}
		id := "nothing-" + in.Name + "-main"
		handoffFile(t, filepath.Join(a.cfg.Handoff.proc, pid, "cgroup"), "0::/n1/"+in.Name+"/"+id+"\n")
		leaf := filepath.Join(base, in.Name, id)
		handoffFile(t, filepath.Join(base, in.Name, "cgroup.procs"), "")
		handoffFile(t, filepath.Join(base, in.Name, "cgroup.kill"), "")
		handoffFile(t, filepath.Join(leaf, "cgroup.kill"), "")
		handoffFile(t, filepath.Join(leaf, "cgroup.procs"), pid+"\n1\n")
		if a.handoff(ctx, 10) == nil {
			t.Fatal("transferred extra process")
		}
		handoffFile(t, filepath.Join(leaf, "cgroup.procs"), pid+"\n")
		if attached {
			for _, name := range []string{"label", "image", "id"} {
				path := filepath.Join(dir, name)
				original, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				handoffFile(t, path, "other")
				if a.handoff(ctx, 10) == nil {
					t.Fatalf("ignored changed %s", name)
				}
				handoffFile(t, path, string(original))
			}
		}
	}
	a.cfg.Handoff.Replace = func(ctx context.Context, x Transfer) error {
		return x.PassOutputs(func([]int) error { return syscall.Exec(filepath.Join(dir, "missing"), args, nil) })
	}
	if err := a.handoff(ctx, 10); err != syscall.ENOENT {
		t.Fatalf("failed exec: %v", err)
	}
	a.cfg.Handoff.Replace = func(ctx context.Context, x Transfer) error {
		state, _ := json.Marshal(x)
		view, _ := json.Marshal(w)
		env := append(os.Environ(), "NOTHING_TEST_TRANSFER="+string(state), "NOTHING_TEST_VIEW="+string(view))
		return x.PassOutputs(func(fds []int) error {
			other, _ := json.Marshal(fds[1:])
			return syscall.Exec(exe, args, append(env, "NOTHING_TEST_FD="+strconv.Itoa(fds[0]), "NOTHING_TEST_PEER_FDS="+string(other)))
		})
	}
	// Interrupt a real long poll rather than calling handoff directly. The
	// watcher must fetch a fresh, full leader view before replacing itself.
	requests := make(chan os.Signal, 1)
	signal.Notify(requests, syscall.SIGUSR2)
	defer signal.Stop(requests)
	a.cfg.Handoff.Request = requests
	watches := 0
	a.cfg.API.HTTP.Transport = handlerTransport{http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		watches++
		q := req.URL.Query()
		if q.Get("bootstrap") != "1" || watches > 3 {
			t.Fatalf("unexpected watch %d: %s", watches, req.URL)
		}
		if watches == 2 {
			if q.Get("index") != "10" || q.Get("wait") == "" {
				t.Fatal("expected long poll")
			}
			if err := syscall.Kill(os.Getpid(), syscall.SIGUSR2); err != nil {
				t.Fatal(err)
			}
			<-req.Context().Done()
			return
		}
		if req.URL.RequestURI() != watchPath+"&index=0&bootstrap=1" || t.Failed() {
			t.Fatal("expected full watch before exec")
		}
		json.NewEncoder(rw).Encode(w)
	})}
	a.watch(ctx, ctx)
	t.Fatal("watch ended without exec")
}
