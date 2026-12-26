package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/server"
)

func TestWorkerProvision(t *testing.T) {
	const ip = "10.1.0.21"
	const pin = "build-7/123"
	for _, tc := range []struct{ mode, calls string }{
		{"succeeded", "up down"}, {"failed", "up down"}, {"cancelled", "up down"},
		{"bad-claim", ""}, {"conflict", ""}, {"setup", "up down"}, {"cleanup", "up down"},
		{"interrupt", "up down"}, {"lost", "up down"}, {"bad-read", "up down"},
		{"during-up", "up down"}, {"abort-failed", "up down"},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			dir := filepath.Join(t.TempDir(), "new")
			hook := workerHookScript(t, `echo "$1" >> calls
[ -s token ] && [ -s worker.key ] && [ "$(cat ip)" = 10.1.0.21 ] || exit 1
case "$1-`+tc.mode+`" in
up-setup|up-abort-failed|down-cleanup) exit 1;;
up-during-up) exec sleep 10;;
esac
`)
			reads, aborts := 0, 0
			var wantPath string
			h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer test" || r.URL.RawQuery != "" || r.Body != nil {
					t.Fatal("wrong request")
				}
				fields := strings.Fields(string(snapshotRead(t, filepath.Join(dir, "worker.key"))))
				if len(fields) != 4 || fields[3] != pin || !strings.HasPrefix(fields[0], "enrolled-10-1-0-21-") {
					t.Fatal("wrong worker identity")
				}
				out := server.RunWorker{Run: pin, Worker: fields[0], Phase: "running"}
				if wantPath != "" && r.URL.Path == wantPath+"/abort" {
					if r.Method != "POST" || r.Context().Err() != nil {
						t.Fatal("invalid abort")
					}
					aborts++
					if tc.mode == "abort-failed" || tc.mode == "conflict" {
						w.WriteHeader(409)
						return
					}
					out.Phase = "cancelled"
					json.NewEncoder(w).Encode(out)
					return
				}
				if wantPath == "" {
					wantPath = "/v1/runs/" + pin + "/worker/" + fields[0]
					if r.Method != "POST" {
						t.Fatal("missing claim")
					}
					if tc.mode == "conflict" {
						http.Error(w, r.Header.Get("Authorization"), 409)
						return
					}
					if tc.mode == "bad-claim" {
						out.Worker = "wrong"
					}
				} else {
					if r.Method != "GET" {
						t.Fatal("repeated claim")
					}
					reads++
					switch tc.mode {
					case "during-up":
						if _, e := os.Stat(filepath.Join(dir, "calls")); e == nil {
							out.Phase = "cancelled"
						}
					case "setup", "abort-failed":
					case "interrupt":
						cancel()
					case "lost":
						w.WriteHeader(409)
						return
					case "bad-read":
						out.Run = "other/1"
					case "cleanup":
						out.Phase = "succeeded"
					default:
						if reads > 1 {
							out.Phase = tc.mode
						}
					}
				}
				if r.URL.Path != wantPath {
					t.Fatal("wrong claim path")
				}
				json.NewEncoder(w).Encode(out)
			})
			c := &api.Client{Token: "test", Addrs: []string{"https://cluster"}, HTTP: &http.Client{Transport: handlerTransport{h}}}
			interval := 200 * time.Millisecond
			if tc.mode == "during-up" {
				interval = 10 * time.Millisecond
			}
			err := provisionWorker(ctx, c, dir, hook, pin, ip, time.Hour, interval)
			if (err == nil) != (tc.mode == "succeeded") || tc.mode == "interrupt" && !errors.Is(err, context.Canceled) || tc.mode == "cleanup" && !strings.Contains(err.Error(), "cleanup failed") {
				t.Fatalf("unexpected result: %v", err)
			}
			if tc.mode == "conflict" && (strings.Contains(err.Error(), "Bearer") || !strings.Contains(err.Error(), "409")) {
				t.Fatal("expected status without response body")
			}
			b, e := os.ReadFile(filepath.Join(dir, "calls"))
			if e != nil && !os.IsNotExist(e) || strings.Join(strings.Fields(string(b)), " ") != tc.calls {
				t.Fatalf("wrong hook calls %q", b)
			}
			if _, e := os.Stat(filepath.Join(dir, "token")); !os.IsNotExist(e) {
				t.Fatal("worker token retained")
			}
			switch tc.mode {
			case "succeeded", "failed", "cancelled", "during-up", "cleanup":
				if aborts != 0 {
					t.Fatal("aborted a terminal run")
				}
			default:
				if aborts != 1 {
					t.Fatal("missing abort")
				}
			}
			if tc.mode == "abort-failed" && !strings.Contains(err.Error(), "could not confirm") {
				t.Fatal("lost abort error")
			}
			if tc.mode == "during-up" && !strings.Contains(err.Error(), "cancelled") {
				t.Fatal("setup not interrupted")
			}
			if tc.mode == "succeeded" && reads != 2 {
				t.Fatal("wrong read count")
			}
		})
	}
}

func TestWorkerProvisionFlags(t *testing.T) {
	for _, args := range []string{"", "-dir /new -hook /hook 10.1.0.21", "-dir /new -hook /hook -run build/1 -run build/2 10.1.0.21", "-dir /new -hook /hook -run build/1 10.1.0.21 extra"} {
		err := dispatch(t.Context(), nil, "worker", append([]string{"provision"}, strings.Fields(args)...))
		if err == nil || !strings.Contains(err.Error(), workerProvisionUsage) {
			t.Fatalf("invalid arguments: %v", err)
		}
	}
}

func TestWorkerProvisionPreflight(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "new")
	hook := workerHookScript(t, "exit 1\n")
	c := &api.Client{Token: "test", Addrs: []string{"https://cluster"}, HTTP: &http.Client{Transport: handlerTransport{http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Fatal("unexpected request") })}}}
	reject := func(pin string) {
		t.Helper()
		if provisionWorker(t.Context(), c, dir, hook, pin, "10.1.0.21", time.Hour, time.Second) == nil {
			t.Fatal("accepted invalid setup")
		}
		if _, err := os.Stat(dir); !os.IsNotExist(err) {
			t.Fatal("wrote credentials")
		}
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "token")
	if err := os.WriteFile(path, []byte("existing"), 0600); err != nil {
		t.Fatal(err)
	}
	if provisionWorker(t.Context(), c, dir, hook, "build/1", "10.1.0.21", time.Hour, time.Second) == nil || string(snapshotRead(t, path)) != "existing" {
		t.Fatal("reused worker directory")
	}
	dir += "-fresh"
	reject("")
	reject("build/0")
	reject("build/1?x")
	c.Addrs = append(c.Addrs, "http://other")
	reject("build/1")
	c.Addrs = c.Addrs[:1]
	c.Token = ""
	reject("build/1")
}
