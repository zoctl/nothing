package agent

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/node"
	"github.com/zoctl/nothing/internal/spec"
)

func slotDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := privateSlots(dir); err != nil {
		t.Fatal(err)
	}
	return dir
}

func stageSlot(t *testing.T, dir, name, contents string) string {
	t.Helper()
	sum := fmt.Sprintf("%x", sha256.Sum256([]byte(contents)))
	path := filepath.Join(dir, sum)
	if err := os.WriteFile(path, []byte(contents), 0500); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, name), []byte(sum+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestSupervisorSlots(t *testing.T) {
	dir := slotDir(t)
	old := stageSlot(t, dir, "current", "old")
	check := func(want string, trial bool) {
		t.Helper()
		path, got, err := selectSlot(dir)
		if err != nil || got != trial || path != want {
			t.Fatalf("selection: %q trial=%v err=%v", path, got, err)
		}
	}
	check(old, false)
	broken := stageSlot(t, dir, "next", "broken")
	check(broken, true)
	check(old, false)
	check(old, false)
	candidate := stageSlot(t, dir, "next", "replacement")
	check(candidate, true)
	wrong, _ := os.Stat(broken)
	if acceptSlot(t.Context(), dir, wrong, "") == nil {
		t.Fatal("confirmed wrong executable")
	}
	fi, err := os.Stat(candidate)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if acceptSlot(ctx, dir, fi, "") == nil {
		t.Fatal("confirmed after cancellation")
	}
	if err := acceptSlot(t.Context(), dir, fi, ""); err != nil {
		t.Fatal(err)
	}
	check(candidate, false)
	if acceptSlot(t.Context(), dir, fi, "") == nil {
		t.Fatal("confirmed twice")
	}
}

func slotReceiver(t *testing.T) (string, func()) {
	t.Helper()
	// Keep the socket name short even under a long test temp directory.
	dir, err := os.MkdirTemp("", "slot-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	path := filepath.Join(dir, "notify")
	c, err := net.ListenUnixgram("unixgram", &net.UnixAddr{Name: path, Net: "unixgram"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return path, func() {
		t.Helper()
		if err := c.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		var buf [32]byte
		n, err := c.Read(buf[:])
		if err != nil || string(buf[:n]) != "READY=1" {
			t.Fatalf("notify: n=%d err=%v", n, err)
		}
	}
}

func TestSupervisorSlotNotify(t *testing.T) {
	dir := slotDir(t)
	old := stageSlot(t, dir, "current", "good")
	candidate := stageSlot(t, dir, "next", "new")
	for _, bad := range []string{"", "@", "relative"} {
		t.Setenv("NOTIFY_SOCKET", bad)
		if execSlot(dir, "missing", true) == nil {
			t.Fatal("missing notify socket accepted")
		}
	}
	path, trial, err := selectSlot(dir)
	if err != nil || !trial || path != candidate {
		t.Fatal("invalid setup consumed next", err)
	}
	fi, err := os.Stat(candidate)
	if err != nil {
		t.Fatal(err)
	}
	if acceptSlot(t.Context(), dir, fi, filepath.Join(dir, "absent")) == nil {
		t.Fatal("failed send accepted")
	}
	if got, err := slotImage(dir, "current"); err != nil || got != old {
		t.Fatal("lost fallback", err)
	}
	socket, receive := slotReceiver(t)
	if err := acceptSlot(t.Context(), dir, fi, socket); err != nil {
		t.Fatal(err)
	}
	receive()
	if got, err := slotImage(dir, "current"); err != nil || got != candidate {
		t.Fatal("not accepted", err)
	}
}

func TestTrialSoakConfig(t *testing.T) {
	const base = "name: n1\nadvertise: n1:1\nservers: [n1:1]\ntoken: x\nrequireEmptyCgroup: true\ntls: {ca: ca, cert: cert, key: key}\n"
	for _, bad := range []string{"null", "''", "0s", "-1s", "10", "soon"} {
		if _, err := Parse([]byte(base + "trialSoak: " + bad)); err == nil || !strings.Contains(err.Error(), "trialSoak") {
			t.Errorf("trialSoak: %s: %v", bad, err)
		}
	}
	data := []byte(base + "trialSoak: 10s")
	if c, err := Parse(data); err != nil || c.TrialSoak != "10s" {
		t.Fatal("valid trialSoak", err)
	}
	if runtime.GOOS == "linux" {
		t.Setenv("NOTHING_UPGRADE_IDLE", "")
		dir := slotDir(t)
		file := filepath.Join(dir, "config")
		if err := os.WriteFile(file, data, 0600); err != nil {
			t.Fatal(err)
		}
		if err := RunTrial(t.Context(), dir, file, "v2", false); err == nil || !strings.Contains(err.Error(), "-slot-notify") {
			t.Fatal("expected notification requirement", err)
		}
	}
}

func TestTrialSoak(t *testing.T) {
	for _, tc := range []string{"ok", "cancel", "replacement", "revision", "stale", "no quorum", "placed", "offline", "populated"} {
		t.Run(tc, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				dir := t.TempDir()
				write := func(name, data string) {
					t.Helper()
					if err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0600); err != nil {
						t.Fatal(err)
					}
				}
				write("cgroup.controllers", "cpu")
				const events = "nothing/n1/cgroup.events"
				n := &spec.Node{Meta: spec.Meta{Kind: spec.KindNode, Name: "n1", UID: 1, Version: 2},
					Spec: spec.NodeSpec{Unschedulable: true}, Status: spec.NodeStatus{Address: "n1:1"}}
				var watches, checks, accepted int
				mux := http.NewServeMux()
				mux.HandleFunc("GET /v1/watch", func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Query().Get("bootstrap") != "1" || watches != checks {
						t.Fatal("expected fresh bootstrap", r.URL)
					}
					watches++
					index := uint64(9 + watches)
					if watches == 2 {
						switch tc {
						case "replacement":
							n.UID++
						case "revision":
							n.Version++
						case "stale":
							index--
						}
					}
					json.NewEncoder(w).Encode(node.Watch{Index: index, Objects: []*spec.Object{n.Object()}})
				})
				mux.HandleFunc("GET /v1/upgrade/trial/n1", func(w http.ResponseWriter, r *http.Request) {
					checks++
					check := api.TrialCheck{Node: n.Name, UID: n.UID, Version: n.Version, Cordoned: true, WatchIndex: uint64(10 + checks), Assignments: new(int)}
					if checks == 2 {
						switch tc {
						case "no quorum":
							http.Error(w, "unavailable", 503)
							return
						case "placed":
							*check.Assignments = 1
						case "offline":
							write("offline.json", "[{}]")
						case "populated":
							write(events, "populated 1")
						}
					}
					json.NewEncoder(w).Encode(check)
				})
				stop := errors.New("stop before starting normal operation")
				a := node.New(node.Config{
					Name: n.Name, Address: n.Status.Address, DataDir: dir, Runtimes: []node.Runtime{node.ExecRuntime()},
					CgroupMount: dir, Cgroup: "/nothing", RequireEmptyCgroup: true,
					API:         &api.Client{Addrs: []string{"https://api"}, HTTP: &http.Client{Transport: splitTransport{mux}}},
					AcceptTrial: func(context.Context) error { accepted++; return stop },
				})
				write(events, "populated 0")
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if tc == "cancel" {
					time.AfterFunc(time.Second, cancel)
				}
				start := time.Now()
				err := a.Run(node.WithTrialSoak(ctx, 16*time.Second))
				switch tc {
				case "ok":
					if !errors.Is(err, stop) || accepted != 1 || watches != 5 || checks != 5 || time.Since(start) != 16*time.Second {
						t.Fatalf("accepted=%d watches=%d checks=%d elapsed=%s: %v", accepted, watches, checks, time.Since(start), err)
					}
				case "cancel":
					if !errors.Is(err, context.Canceled) || accepted != 0 || watches != 1 || time.Since(start) != time.Second {
						t.Fatal("did not stop during wait", err)
					}
				default:
					if err == nil || accepted != 0 || watches != 2 || time.Since(start) != 5*time.Second {
						t.Fatalf("accepted=%d watches=%d: %v", accepted, watches, err)
					}
				}
			})
		})
	}
}

func TestSupervisorSlotTimeout(t *testing.T) {
	if dir := os.Getenv("NOTHING_TEST_TIMED_SLOT"); dir != "" {
		t.Fatal(execSlot(dir, "config", true))
	}
	dir := slotDir(t)
	socket, receive := slotReceiver(t)
	stageSlot(t, dir, "current", `#!/bin/sh
[ "$#" = 5 ] && [ -z "${NOTIFY_SOCKET+x}" ]`)
	stageSlot(t, dir, "next", `#!/bin/sh
[ "$6" = -trial ] && [ "$8" = -slot-notify ] && [ -n "$NOTIFY_SOCKET" ] || exit 2
printf x
read line`)
	start := func() *exec.Cmd {
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestSupervisorSlotTimeout$")
		cmd.Env = append(os.Environ(), "NOTHING_TEST_TIMED_SLOT="+dir, "NOTIFY_SOCKET="+socket)
		return cmd
	}
	trial := start()
	stdin, err := trial.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	defer stdin.Close()
	stdout, err := trial.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := trial.Start(); err != nil {
		t.Fatal(err)
	}
	var buf [1]byte
	_, readErr := stdout.Read(buf[:])
	// Simulate systemd killing the stuck candidate, then starting the unit again.
	killErr := trial.Process.Kill()
	if err := trial.Wait(); err == nil || readErr != nil || buf[0] != 'x' || killErr != nil {
		t.Fatal("candidate did not reach timeout", err, readErr, killErr)
	}
	if out, err := start().CombinedOutput(); err != nil {
		t.Fatalf("fallback: %s: %v", out, err)
	}
	receive()
}

func TestSupervisorSlotsInvalid(t *testing.T) {
	dir := slotDir(t)
	old := stageSlot(t, dir, "current", "good")
	next := filepath.Join(dir, "next")
	for _, v := range []string{"../other", strings.ToUpper(filepath.Base(old)), strings.Repeat("0", 64), filepath.Base(old) + "\n\n"} {
		if err := os.WriteFile(next, []byte(v), 0600); err != nil {
			t.Fatal(err)
		}
		if _, _, err := selectSlot(dir); err == nil {
			t.Fatal("accepted bad marker")
		}
		if path, trial, err := selectSlot(dir); err != nil || trial || path != old {
			t.Fatal("lost fallback", err)
		}
	}
	if err := os.Symlink("current", next); err != nil {
		t.Fatal(err)
	}
	if _, _, err := selectSlot(dir); err == nil {
		t.Fatal("accepted symlink")
	}
	image := stageSlot(t, dir, "next", "not a match")
	if err := os.Chmod(image, 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := slotImage(dir, "next"); err == nil {
		t.Fatal("accepted writable executable")
	}
	if err := os.WriteFile(image, []byte("changed"), 0500); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(image, 0500); err != nil {
		t.Fatal(err)
	}
	if _, _, err := selectSlot(dir); err == nil {
		t.Fatal("accepted changed contents")
	}
	if err := os.Chmod(dir, 0755); err != nil {
		t.Fatal(err)
	}
	if privateSlots(dir) == nil {
		t.Fatal("accepted shared dir")
	}
}

// A shell stands in for each pinned binary. The candidate exits before
// acceptance. The next invocation must exec current with no trial flag.
func TestSupervisorSlotsExec(t *testing.T) {
	if dir := os.Getenv("NOTHING_TEST_EXEC_SLOT"); dir != "" {
		t.Fatal(execSlot(dir, "file with spaces", false))
	}
	dir := slotDir(t)
	const script = `#!/bin/sh
set -eu
[ "$1" = agent ] && [ "$2" = -part ] && [ "$3" = supervisor ] && [ "$4" = -config ] && [ "$5" = 'file with spaces' ] || exit 2
printf '%s %s\n' "$$" "$#" >&3
`
	stageSlot(t, dir, "current", script+`[ "$#" = 5 ]`)
	stageSlot(t, dir, "next", script+`[ "$6" = -trial ] && [ "$7" = "$NOTHING_TEST_EXEC_SLOT" ] || exit 2
exit 23`)
	for i, want := range []int{23, 0} {
		output, err := os.CreateTemp(dir, "fd")
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestSupervisorSlotsExec$")
		cmd.Env = append(os.Environ(), "NOTHING_TEST_EXEC_SLOT="+dir)
		cmd.ExtraFiles = []*os.File{output}
		out, err := cmd.CombinedOutput()
		output.Close()
		if cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != want {
			t.Fatalf("start %d: %v %s", i, err, out)
		}
		data, err := os.ReadFile(output.Name())
		if err != nil || string(data) != fmt.Sprintf("%d %d\n", cmd.Process.Pid, 7-2*i) {
			t.Fatalf("fd 3: %q %v", data, err)
		}
	}
}
