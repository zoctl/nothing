package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zoctl/nothing/internal/agent"
	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/spec"
)

func TestAutoscalerConfig(t *testing.T) {
	const base = "name: node1\nadvertise: a:1\nservers: [a:1]\ntoken: x\nserver: true\ntls: {ca: ca, cert: cert, key: key}\nautoscalers: "
	const valid = "[{name: web, uid: 7, max: 5, metricsFile: /var/run/web, apply: true}]"
	if _, err := agent.Parse([]byte(base + valid)); err != nil {
		t.Fatal(err)
	}
	for _, v := range []string{"null", "[]", "[{name: web, max: 5}]", strings.Replace(valid, "/var/run/web", "../file", 1), strings.Replace(valid, "apply:", "Apply:", 1), "[{name: web, uid: 7, max: 5},{name: web, uid: 8, max: 5}]"} {
		if _, err := agent.Parse([]byte(base + v)); err == nil {
			t.Error(v)
		}
	}
	if _, err := agent.Parse([]byte(strings.Replace(base, "server: true", "server: false", 1) + valid)); err == nil {
		t.Fatal("accepted worker")
	}
}

func TestAutoscaleController(t *testing.T) {
	for _, tc := range []string{"queue", "schedule", "preview", "pin preview", "replaced", "ceiling", "metrics missing", "stale", "term loss", "conflict", "cli"} {
		t.Run(tc, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				s, ins := scaleFixtures()
				a := &spec.Autoscale{Min: 1, Max: 5, Mode: "apply", Metrics: []spec.ScaleMetric{{Name: "queue", PerReplica: 20}}}
				s.Spec.Autoscale = a
				path := filepath.Join(t.TempDir(), "sample")
				stamp := time.Now()
				if tc == "stale" {
					stamp = stamp.Add(-time.Minute)
				}
				if err := os.WriteFile(path, []byte("Service/web 7 11 "+stamp.UTC().Format(time.RFC3339)+"\nqueue 100\n"), 0600); err != nil {
					t.Fatal(err)
				}
				pin := agent.Autoscaler{Name: "web", UID: 7, Max: 5, Apply: true, MetricsFile: path}
				switch tc {
				case "schedule":
					a.Metrics = nil
					a.Schedules = []spec.ScaleSchedule{{Cron: "* * * * *", Min: 5}}
				case "preview":
					a.Mode = "preview"
				case "pin preview":
					pin.Apply = false
				case "replaced":
					pin.UID++
				case "ceiling":
					pin.Max--
				case "metrics missing":
					pin.MetricsFile = ""
				}
				var term atomic.Uint64
				var reads, posts atomic.Int32
				h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if tc != "cli" && r.Header.Get("X-Nothing-Forwarded") != "autoscale" {
						t.Error("unfenced request")
					}
					switch r.Method + " " + r.URL.Path {
					case "GET /v1/objects/Service/web":
						if reads.Add(1) == 2 {
							if tc == "term loss" {
								term.Store(0)
							}
							if tc == "conflict" {
								s.Version++
							}
						}
						json.NewEncoder(w).Encode(s)
					case "GET /v1/objects/Instance":
						json.NewEncoder(w).Encode(ins)
					case "POST /v1/apply-checked":
						posts.Add(1)
						(autoscaleCase{write: 3}).checkApply(t, r.Body, s)
						fmt.Fprint(w, `[{"ref":"Service/web","action":"changed"}]`)
					default:
						t.Errorf("unexpected %s", r.URL)
					}
				})
				c := &api.Client{Token: "test", Addrs: []string{"https://cluster"}, HTTP: &http.Client{Transport: handlerTransport{h}}}
				if tc == "cli" {
					if err := autoscale(ctx, io.Discard, c, strings.Fields("--apply --max 5 web")); err == nil || posts.Load() != 0 {
						t.Fatal("competing CLI")
					}
					return
				}
				var result string
				go runAutoscalers(ctx, c, []agent.Autoscaler{pin}, term.Load, func(f string, args ...any) { result = fmt.Sprintf(f, args...) })
				synctest.Wait()
				if reads.Load() != 0 {
					t.Fatal("read as follower")
				}
				term.Store(1)
				time.Sleep(time.Second)
				synctest.Wait()
				cancel()
				synctest.Wait()
				if (posts.Load() == 1) != (tc == "queue" || tc == "schedule") || posts.Load() > 1 {
					t.Fatalf("posts=%d %s", posts.Load(), result)
				}
				if (tc == "preview" || tc == "pin preview") && !strings.Contains(result, "2 -> 3 apply=false") {
					t.Fatal(result)
				}
				if strings.Contains(result, "queue") || strings.Contains(result, path) {
					t.Fatal("leaked collector details")
				}
			})
		})
	}
}
