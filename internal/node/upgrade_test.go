package node

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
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

func TestHandoffHeartbeat(t *testing.T) {
	a := upgradeAgent(t, nil)
	a.cfg.UpgradeIdle = nil
	if got := a.heartbeat().Status.IdleUpgrade; got != spec.UpgradeManual {
		t.Fatal(got)
	}
	a.cfg.Handoff = &Handoff{Service: "web"}
	if got := a.heartbeat().Status.IdleUpgrade; got != spec.UpgradeHandoff {
		t.Fatal(got)
	}
}

func TestRescueHeartbeat(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := upgradeAgent(t, nil)
		a.cfg.UpgradeIdle = nil
		a.cfg.Handoff = &Handoff{Service: "web"}
		if got := a.heartbeat().Status.Rescue; got != "" {
			t.Fatal(got)
		}
		a.cfg.Handoff.Rescue = true
		check := func(want spec.RescueStatus) {
			t.Helper()
			s := a.heartbeat().Status
			if s.IdleUpgrade != spec.UpgradeManual || s.FleetOnly || s.Rescue != want {
				t.Fatalf("want manual rescue %s, got %+v", want, s)
			}
		}
		check(spec.RescueWaiting)
		a.recordCheckpoint(nil)
		check(spec.RescueSent)
		time.Sleep(20 * time.Second)
		a.recordCheckpoint(nil)
		time.Sleep(10 * time.Second)
		check(spec.RescueSent)
		time.Sleep(20 * time.Second)
		check(spec.RescueDeferred)
		a.recordCheckpoint(nil)
		a.recordCheckpoint(fmt.Errorf("cannot send"))
		check(spec.RescueDeferred)
		a.cfg.Handoff.Incoming = &Transfer{}
		check(spec.RescueConsumed)
	})
}

func TestFallbackWatch(t *testing.T) {
	n, _ := handoffAssignment()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	watches := 0
	a := upgradeAgent(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		watches++
		if r.URL.Query().Get("bootstrap") != "1" || watches > 3 {
			t.Fatal("expected full leader checks around long poll")
		}
		n.Spec.Unschedulable = watches == 1
		json.NewEncoder(w).Encode(Watch{Index: uint64(10 + watches), Objects: []*spec.Object{n.Object()}})
	}))
	a.cfg.Address = n.Status.Address
	a.cfg.UpgradeIdle = nil
	var sent []uint64
	a.cfg.Handoff = &Handoff{
		Service: "app", Incoming: &Transfer{NodeUID: n.UID, Index: 10},
		BeforeSync: func(i uint64) error { sent = append(sent, i); return nil },
		Disarm: func() error {
			if watches != 3 {
				t.Fatal("discarded a cordoned view")
			}
			cancel()
			return nil
		},
	}
	a.watch(ctx, ctx)
	if a.cfg.Handoff.BeforeSync != nil || a.cfg.Handoff.Disarm != nil || fmt.Sprint(sent) != "[11 12 13]" || a.upgradeState() != spec.UpgradeManual {
		t.Fatalf("fallback still available or wrong floors %v", sent)
	}
}

func TestRescueWatchFloor(t *testing.T) {
	n, _ := handoffAssignment()
	n.Version = 11
	watches := 0
	a := upgradeAgent(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("bootstrap") != "1" {
			t.Fatal("not leader")
		}
		watches++
		switch watches {
		case 1:
			json.NewEncoder(w).Encode(Watch{Index: 10, Objects: []*spec.Object{n.Object()}})
		case 2:
			json.NewEncoder(w).Encode(Watch{Index: 13, Delta: true})
		default:
			t.Fatal("reconciled after failed floor transfer")
		}
	}))
	a.cfg.UpgradeIdle = nil
	var floors []uint64
	a.cfg.Handoff = &Handoff{Service: "app", Rescue: true, BeforeSync: func(index uint64) error {
		floors = append(floors, index)
		if index == 13 {
			return fmt.Errorf("parent unavailable")
		}
		if len(a.seen) != 0 {
			t.Fatal("reconciled before floor transfer")
		}
		return nil
	}}
	if got := a.heartbeat().Status.IdleUpgrade; got != spec.UpgradeManual {
		t.Fatal(got)
	}
	a.watch(t.Context(), t.Context())
	if got := a.heartbeat().Status.Rescue; got != spec.RescueDeferred {
		t.Fatalf("failed checkpoint: %s", got)
	}
	if fmt.Sprint(floors) != "[11 13]" || len(a.seen) != 1 {
		t.Fatalf("floors %v seen %d", floors, len(a.seen))
	}
	if err := os.WriteFile(filepath.Join(a.cfg.DataDir, "offline.json"), []byte("[]"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := a.Run(t.Context()); err == nil || !strings.Contains(err.Error(), "offline plan") {
		t.Fatalf("offline rescue: %v", err)
	}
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

func TestFleetReply(t *testing.T) {
	version := ""
	a := upgradeAgent(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("fleet") != "v2" || r.URL.Query().Get("idle") != "1" {
			t.Fatal(r.URL)
		}
		fmt.Fprintf(w, `{"idle":true,"index":10,"fleet":%q}`, version)
	}))
	a.cfg.FleetOnly = true
	a.sync(t.Context(), nil)
	for _, version = range []string{"", "v1", "v2"} {
		if a.upgradeIdle(t.Context(), 10) != (version == "v2") {
			t.Fatal(version)
		}
	}
}

func TestUpgradeIdleTraffic(t *testing.T) {
	busy, approved, sealed := true, false, false
	calls := 0
	a := upgradeAgent(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if calls == 2 { // a session arrived during the quorum read
			busy = true
		}
		fmt.Fprintf(w, `{"idle":%t,"index":10,"fleet":"v2"}`, approved)
	}))
	a.cfg.FleetOnly = true
	a.cfg.TrafficIdle = func(final bool) bool {
		if busy {
			return false
		}
		sealed = final
		return true
	}
	a.sync(t.Context(), nil)
	check := func(exit bool, wantCalls int, reason spec.IdleUpgrade) {
		t.Helper()
		if got := a.upgradeIdle(t.Context(), 10); got != exit || sealed != exit || calls != wantCalls || a.upgradeState() != reason {
			t.Fatalf("exit=%v sealed=%v calls=%d wait=%s", got, sealed, calls, a.upgradeState())
		}
	}
	check(false, 0, spec.UpgradeTraffic)
	busy = false
	check(false, 1, spec.UpgradeCheck)
	approved = true
	check(false, 2, spec.UpgradeTraffic)
	busy = false
	check(true, 3, spec.UpgradeCheck)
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

func TestSupervisorTrial(t *testing.T) {
	for _, tc := range []string{
		"offline", "unreachable", "timeout", "zero", "unchanged", "delta", "missing", "duplicate",
		"other address", "not cordoned", "lost runtime", "populated", "lost", "running", "no quorum",
		"old server", "other node", "replacement", "new revision", "behind", "uncordoned", "placed",
		"missing count", "stale watch", "failover", "write failed", "ok",
	} {
		t.Run(tc, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()
				n := &spec.Node{Meta: spec.Meta{Kind: spec.KindNode, Name: "n1", UID: 1, Version: 2}, Spec: spec.NodeSpec{Unschedulable: true}, Status: spec.NodeStatus{Address: "n1:4650", Runtimes: []string{spec.RuntimeExec}}}
				in := protectedService()
				in.Status.Phase = spec.PhaseStopped
				probe := Watch{Index: 10}
				populated := "0"
				switch tc {
				case "zero":
					probe.Index = 0
				case "unchanged":
					probe.Unchanged = true
				case "delta":
					probe.Delta = true
				case "missing":
					n.Name = "elsewhere"
				case "duplicate":
					probe.Objects = append(probe.Objects, n.Object())
				case "other address":
					n.Status.Address = "n2:4650"
				case "not cordoned":
					n.Spec.Unschedulable = false
				case "lost runtime":
					n.Status.Runtimes = []string{spec.RuntimeContainerd}
				case "populated":
					populated = "1"
				case "lost":
					in.Status.Phase = spec.PhaseLost
				case "running":
					in.Status.Phase = spec.PhaseRunning
				}
				probe.Objects = append(probe.Objects, n.Object(), in.Object())
				accepted := false
				var attempts, watches, checks, syncs int
				h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method != "GET" {
						if !accepted {
							t.Error("wrote before acceptance", r.URL)
						}
						return
					}
					if r.URL.RequestURI() == "/v1/upgrade/trial/n1" {
						checks++
						if watches != 1 || accepted {
							t.Error("quorum check out of sequence")
						}
						check := api.TrialCheck{Node: n.Name, UID: n.UID, Version: n.Version, Cordoned: true, WatchIndex: 11, Assignments: new(int)}
						switch tc {
						case "failover":
							if checks == 1 {
								http.Error(w, "leader unavailable", 503)
								return
							}
							if r.URL.Host != "other" {
								t.Error("expected the next server")
							}
						case "no quorum":
							http.Error(w, "unavailable", 503)
							return
						case "old server":
							http.NotFound(w, r)
							return
						case "other node":
							check.Node = "n2"
						case "replacement":
							check.UID++
						case "new revision":
							check.Version++
						case "behind":
							check.WatchIndex = 9
						case "uncordoned":
							check.Cordoned = false
						case "placed":
							*check.Assignments = 1
						case "missing count":
							check.Assignments = nil
						}
						json.NewEncoder(w).Encode(check)
						return
					}
					watches++
					if r.URL.RequestURI() != watchPath+"&index=0&bootstrap=1" {
						t.Error("not a full leader request", r.URL)
					}
					if tc == "populated" || tc == "offline" {
						t.Error("watched with local work")
					}
					if watches == 1 {
						if accepted {
							t.Error("accepted before first watch")
						}
						switch tc {
						case "timeout":
							// A late success must not outlive the whole trial budget.
							time.Sleep(16 * time.Second)
						case "unreachable":
							http.Error(w, "unavailable", 503)
							return
						}
						json.NewEncoder(w).Encode(probe)
						return
					}
					if !accepted {
						t.Error("normal watch before acceptance")
					}
					if tc == "stale watch" && watches == 2 {
						json.NewEncoder(w).Encode(Watch{Index: 10})
						return
					}
					json.NewEncoder(w).Encode(Watch{Index: 11, Objects: []*spec.Object{n.Object()}})
				})
				a := upgradeAgent(t, h)
				if tc == "failover" {
					a.cfg.API.Addrs = append(a.cfg.API.Addrs, "http://other")
				}
				a.cfg.Address = "n1:4650"
				a.cfg.UpgradeIdle = nil
				a.cfg.RequireEmptyCgroup = true
				if tc == "offline" {
					if err := os.WriteFile(filepath.Join(a.cfg.DataDir, "offline.json"), []byte(`[{}]`), 0600); err != nil {
						t.Fatal(err)
					}
				}
				cg, err := newCgroups(fakeCgroups(t, "cpu"), "/nothing", "n1")
				if err != nil {
					t.Fatal(err)
				}
				a.cg = cg
				if err := cgwrite(filepath.Join(cg.mount, cg.base), "cgroup.events", "populated "+populated+"\n"); err != nil {
					t.Fatal(err)
				}
				a.cfg.AcceptTrial = func(context.Context) error {
					attempts++
					if tc == "write failed" {
						return fmt.Errorf("slot unavailable")
					}
					accepted = true
					return nil
				}
				a.cfg.OnSync = func(objs []*spec.Object) {
					syncs++
					if !accepted || len(objs) != 1 {
						t.Error("reconciled probe")
					}
					cancel()
				}
				err = a.Run(ctx)
				if tc == "ok" || tc == "stale watch" || tc == "failover" {
					want, wantChecks := 2, 1
					if tc == "stale watch" {
						want++
					}
					if tc == "failover" {
						wantChecks++
					}
					if err != nil || !accepted || attempts != 1 || checks != wantChecks || watches != want || syncs != 1 {
						t.Fatalf("%v accepted=%v attempts=%d checks=%d watches=%d syncs=%d", err, accepted, attempts, checks, watches, syncs)
					}
				} else if err == nil || accepted || syncs != 0 || watches > 1 || (attempts == 1) != (tc == "write failed") || ctx.Err() != nil {
					t.Fatalf("%v accepted=%v attempts=%d watches=%d syncs=%d", err, accepted, attempts, watches, syncs)
				}
			})
		})
	}
}
