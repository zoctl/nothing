package node

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/spec"
)

func upgradeAgent(t *testing.T, h http.Handler) *Agent {
	t.Helper()
	dir := t.TempDir()
	control := filepath.Join(dir, "version")
	if err := os.WriteFile(control, []byte("v2"), 0600); err != nil {
		t.Fatal(err)
	}
	return New(Config{
		Name: "n1", Version: "v1", ControlVersion: control, DataDir: dir,
		Runtimes: []Runtime{ExecRuntime()}, InstalledVersion: func(string) string { return "v2" },
		UpgradeIdle: func() bool { return true },
		API:         &api.Client{Addrs: []string{"http://api"}, HTTP: &http.Client{Transport: handlerTransport{h}}},
	})
}

func TestUpgradeIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var watches, asks int
		h := http.NewServeMux()
		h.HandleFunc("GET /v1/watch", func(w http.ResponseWriter, r *http.Request) {
			watches++
			switch watches {
			case 1:
				if r.URL.Query().Get("bootstrap") != "1" {
					t.Error("no initial leader watch")
				}
				lost := protectedService()
				lost.Status.Phase = spec.PhaseLost
				lost.Spec.Desired = spec.DesiredStop
				json.NewEncoder(w).Encode(Watch{Index: 10, Objects: []*spec.Object{lost.Object()}})
			case 2:
				time.Sleep(30 * time.Second)
				http.Error(w, "watch unavailable", http.StatusServiceUnavailable)
			case 3:
				json.NewEncoder(w).Encode(Watch{Index: 11})
			default:
				if watches > 4 {
					t.Error("watched again after upgrade")
					<-r.Context().Done()
					return
				}
				time.Sleep(30 * time.Second)
				json.NewEncoder(w).Encode(Watch{Index: 11, Unchanged: true})
			}
		})
		h.HandleFunc("POST /v1/nodes/n1/heartbeat", func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Get("idle") != "1" {
				return
			}
			asks++
			if watches < 3 {
				t.Error("asked to exit on a failed watch")
			}
			if asks == 1 { // old leader
				fmt.Fprint(w, `{"ok":true}`)
				return
			}
			fmt.Fprint(w, `{"idle":true,"index":11}`)
		})
		h.HandleFunc("POST /v1/nodes/n1/status", func(http.ResponseWriter, *http.Request) {})
		a := upgradeAgent(t, h)
		ctx, cancel := context.WithTimeout(t.Context(), 80*time.Second)
		defer cancel()
		if err := a.Run(ctx); err != nil || ctx.Err() != nil || asks != 2 || watches != 4 {
			t.Fatalf("run: %v, ctx: %v, asks=%d watches=%d", err, ctx.Err(), asks, watches)
		}
	})
}

func TestUpgradeIdleCgroup(t *testing.T) {
	mount := fakeCgroups(t, "cpu")
	cg, err := newCgroups(mount, "/nothing", "n1")
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(mount, cg.base)
	set := func(value string) {
		t.Helper()
		if err := cgwrite(dir, "cgroup.events", "populated "+value+"\n"); err != nil {
			t.Fatal(err)
		}
	}
	calls := 0
	a := upgradeAgent(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if calls == 1 {
			set("1")
		}
		fmt.Fprint(w, `{"idle":true,"index":10}`)
	}))
	a.cfg.RequireEmptyCgroup = true
	a.cg = cg
	a.sync(t.Context(), nil)
	blocked := func(wantCalls int) {
		t.Helper()
		if a.upgradeIdle(t.Context(), 10) || a.upgradeState() != spec.UpgradeCgroup || calls != wantCalls {
			t.Fatalf("state=%s calls=%d", a.upgradeState(), calls)
		}
	}
	blocked(0) // missing events
	set("1")
	blocked(0)
	set("0")
	blocked(1) // populated while the leader was checking
	set("0")
	if !a.upgradeIdle(t.Context(), 10) || calls != 2 {
		t.Fatal("did not retry on empty cgroup")
	}
}

func TestUpgradeIdleChecks(t *testing.T) {
	var calls int
	const yes = `{"idle":true,"index":10}`
	answer := yes
	live := true
	var change func()
	a := upgradeAgent(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if change != nil {
			change()
		}
		fmt.Fprint(w, answer)
	}))
	a.cfg.UpgradeIdle = func() bool { return live }
	check := func(want bool) {
		t.Helper()
		if got := a.upgradeIdle(t.Context(), 10); got != want {
			t.Fatalf("got %t, want %t", got, want)
		}
	}
	state := func(want spec.IdleUpgrade) {
		t.Helper()
		if got := a.heartbeat().Status.IdleUpgrade; got != want {
			t.Fatalf("idle upgrade = %q, want %q", got, want)
		}
	}
	check(false) // no watch
	state(spec.UpgradeWatch)
	a.sync(t.Context(), nil)
	a.mine["work"] = true
	check(false)
	state(spec.UpgradeAssignments)
	delete(a.mine, "work")
	a.runners["work"] = &runner{done: make(chan struct{})}
	check(false)
	state(spec.UpgradeRunners)
	close(a.runners["work"].done)
	a.dirty["work"] = StatusUpdate{}
	check(false)
	state(spec.UpgradeReports)
	delete(a.dirty, "work")
	a.sending++
	check(false)
	state(spec.UpgradeReports)
	a.sending--
	live = false
	check(false)
	state(spec.UpgradeControl)
	live = true
	a.cfg.Version = "v2"
	check(false)
	state(spec.UpgradeEnabled)
	a.cfg.Version = "v1"
	plan := filepath.Join(a.cfg.DataDir, "offline.json")
	if err := os.WriteFile(plan, []byte(`[{}]`), 0600); err != nil {
		t.Fatal(err)
	}
	check(false)
	state(spec.UpgradePlan)
	if err := os.Remove(plan); err != nil {
		t.Fatal(err)
	}
	if calls != 0 {
		t.Fatal("asked leader while ineligible")
	}
	for _, answer = range []string{`{"idle":true,"index":9}`, `{"idle":false,"index":11}`, `{}`, `bad`} {
		check(false)
	}
	state(spec.UpgradeCheck)
	answer = yes
	change = func() { live = false }
	check(false)
	live = true
	change = nil
	check(true)
	a.cfg.UpgradeIdle = nil
	state(spec.UpgradeManual)
	a.cfg.ControlVersion = ""
	state("")
}
