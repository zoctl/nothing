package main

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/zoctl/nothing/internal/api"
)

func TestResilience(t *testing.T) {
	responses := map[string]string{
		"/v1/status": `{"peers":["a:1","b:1","c:1"],"learners":["d:1"]}`,
		"/v1/objects/Node": `[
			{"kind":"Node","name":"d","status":{"address":"d:1","ready":true,"runtimes":["exec"]}},
			{"kind":"Node","name":"c","status":{"address":"c:1","ready":true,"runtimes":["exec"]}},
			{"kind":"Node","name":"b","status":{"address":"b:1","ready":true,"runtimes":["exec"]}},
			{"kind":"Node","name":"a","status":{"address":"a:1","ready":true,"runtimes":["exec"],"volumes":{"logs":"/logs","data":"/data"}}}]`,
		"/v1/objects/Service": `[
			{"kind":"Service","name":"web","spec":{"run":{"exec":"web"}}},
			{"kind":"Service","name":"db","spec":{"run":{"exec":"db"},"volumes":[{"volume":"data","path":"/data"}]}}]`,
		"/v1/objects/Instance": `[
			{"kind":"Instance","name":"web-1","owner":"Service/web","spec":{"node":"b","desired":"run"},"status":{"ready":true}},
			{"kind":"Instance","name":"old","owner":"Service/web","spec":{"node":"d","desired":"stop"},"status":{"phase":"stopped"}},
			{"kind":"Instance","name":"db-1","owner":"Service/db","spec":{"node":"a","desired":"run","template":{"volumes":[{"volume":"data","path":"/data"}]}},"status":{"ready":true}}]`,
	}
	calls := map[string]int{}
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.RequestURI()
		if r.Method != http.MethodGet || responses[path] == "" {
			t.Fatalf("unexpected %s %s", r.Method, path)
		}
		calls[path]++
		fmt.Fprint(w, responses[path])
	})
	c := &api.Client{Addrs: []string{"http://cluster"}, HTTP: &http.Client{Transport: handlerTransport{h}}}
	var out bytes.Buffer
	run := func(args ...string) error {
		out.Reset()
		return resilience(context.Background(), &out, c, args)
	}
	if err := run(); err != nil {
		t.Fatal(err)
	}
	for path := range responses {
		if calls[path] != 1 {
			t.Errorf("%s read %d times", path, calls[path])
		}
	}
	const want = `ready voters (3/3): a, b, c
singletons: db, web
lose a: voters=2/3 quorum=2 ok
  lost local volumes on a: data, logs
  Service/db lost=1 ready=0 volumes=a/data unplaced=1: no node fits: 3 no volume data
lose b: voters=2/3 quorum=2 ok
  Service/web lost=1 ready=0 fits=c
lose c: voters=2/3 quorum=2 ok
lose d: voters=3/3 quorum=2 ok
`
	if out.String() != want {
		t.Fatalf("got:\n%swant:\n%s", out.String(), want)
	}
	if err := run("--fail"); err == nil || out.String() != want {
		t.Fatalf("preflight should print every scenario and fail: %v\n%s", err, out.String())
	}
	if err := run("--lose", "b", "--require-quorum"); err != nil {
		t.Fatal(err)
	}
	if err := run("--lose", "a,b", "--require-quorum"); err == nil {
		t.Fatal("accepted minority")
	}
	if err := run("--lose", "b", "--fail"); err == nil {
		t.Error("losing the only ready copy should fail even when a replacement fits")
	}
	if err := run("--lose", "c", "--fail"); err != nil {
		t.Fatal(err)
	}
	const combined = `ready voters (3/3): a, b, c
singletons: db, web
lose a,c: voters=1/3 quorum=2 lost (placements require quorum)
  lost local volumes on a: data, logs
`
	responses["/v1/objects/Instance"] = `[]`
	if err := run("--fail", "--lose=c,a"); err == nil || out.String() != combined {
		t.Fatalf("combined loss: %v\n%s", err, out.String())
	}
	if err := run("--all-pairs"); err != nil || strings.Count(out.String(), "lose ") != 6 || !strings.Contains(out.String(), "lose a,c: voters=1/3") {
		t.Fatalf("pairs: %v %s", err, out.String())
	}
	if err := run("--lose-domain=name=b", "--require-quorum"); err != nil || !strings.Contains(out.String(), "lose b: voters=2/3") {
		t.Fatalf("domain: %v %s", err, out.String())
	}
	for _, args := range [][]string{{"--lose-domain=foo"}, {"--lose-domain=rack=unknown"}, {"--lose-domain=name=a", "--lose-domain=name=b"}, {"--all-pairs", "--lose=a"}} {
		if run(args...) == nil {
			t.Errorf("accepted %v", args)
		}
	}
	responses["/v1/objects/Node"] = strings.Replace(responses["/v1/objects/Node"], `"address":"c:1"`, `"address":"c:1","version":"supervisor-only"`, 1)
	if run("--lose=b", "--require-quorum") == nil || !strings.Contains(out.String(), "voters=1/3") {
		t.Fatalf("counted supervisor-only voter: %s", out.String())
	}
	responses["/v1/status"] = `{"peers":["a:1","b:1","absent:1"]}`
	if err := run("--fail", "--lose", "b"); err == nil || !strings.Contains(out.String(), "voters=1/3") {
		t.Fatalf("unmapped voter counted as up: %v\n%s", err, out.String())
	}
	for _, names := range []string{"missing", "a,a", "a,", ""} {
		if err := run("--lose", names); err == nil || out.Len() != 0 {
			t.Errorf("invalid loss %q: %v\n%s", names, err, out.String())
		}
	}
	for _, flags := range [][]string{{"--minimum-spare=0%"}, {"--minimum-spare=101%"}, {"--minimum-spare=20"}, {"--minimum-spare=20.1%"}, {"--minimum-spare=1%", "--minimum-spare=2%"}} {
		if run(flags...) == nil || out.Len() != 0 {
			t.Errorf("accepted %v", flags)
		}
	}
	if run("--minimum-spare-disk=12%", "--minimum-spare-disk=20%") == nil || run("--minimum-spare-iops=101%") == nil {
		t.Fatal("accepted invalid storage thresholds")
	}
	if run("--minimum-spare-disk=10%") == nil || out.Len() != 0 {
		t.Fatal("accepted missing catch-up status for disk")
	}
	if run("--minimum-spare=20%") == nil || out.Len() != 0 {
		t.Fatal("accepted missing catch-up status")
	}
	responses["/v1/status"] = `{"peers":["a:1","b:1","c:1"],"caught_up":true}`
	responses["/v1/objects/Node"] = strings.ReplaceAll(responses["/v1/objects/Node"], `"version":"supervisor-only",`, ``)
	if run("--lose=d", "--minimum-spare=20%") == nil || !strings.Contains(out.String(), "unknown capacity") {
		t.Fatal(out.String())
	}
	responses["/v1/objects/Node"] = strings.ReplaceAll(responses["/v1/objects/Node"], `"ready":true`, `"ready":true,"cpu":1000,"memory":500`)
	responses["/v1/objects/Instance"] = `[{"kind":"Instance","name":"busy","owner":"Job/busy","spec":{"node":"a","desired":"run","template":{"resources":{"memory":900,"cpu":900}}}}]`
	if err := run("--lose=d", "--minimum-spare", "66%", "--fail"); err != nil || !strings.Contains(out.String(), "cpu=70% memory=66% ok") {
		t.Fatalf("boundary: %v %s", err, out.String())
	}
	if err := run("--minimum-spare=67%"); err == nil || !strings.Contains(err.Error(), "3 of 4 scenarios") || strings.Count(out.String(), "below minimum") != 3 {
		t.Fatalf("aggregate: %v %s", err, out.String())
	}
	if run("--lose=b,c", "--minimum-spare=1%") == nil || !strings.Contains(out.String(), "no quorum") {
		t.Fatal(out.String())
	}
	if run("--lose=d", "--minimum-spare-disk=1%") == nil || !strings.Contains(out.String(), "no offer") {
		t.Fatalf("passed without disk offers: %s", out.String())
	}
	responses["/v1/objects/Node"] = strings.ReplaceAll(responses["/v1/objects/Node"], `"memory":500`, `"memory":500,"disk":1000,"iops":100`)
	responses["/v1/objects/Instance"] = strings.Replace(responses["/v1/objects/Instance"], `"cpu":900`, `"cpu":900,"disk":600,"iops":91`, 1)
	if err := run("--lose=d", "--minimum-spare=66%", "--minimum-spare-disk=80%", "--minimum-spare-iops=69%"); err != nil ||
		!strings.Contains(out.String(), "spare disk (minimum 80%): 80% ok") || !strings.Contains(out.String(), "spare IOPS (minimum 69%): 69% ok") {
		t.Fatalf("storage boundaries: %v %s", err, out.String())
	}
	for _, flag := range []string{"--minimum-spare-iops=70%", "--minimum-spare-disk=81%"} {
		if err := run(flag); err == nil || !strings.Contains(err.Error(), "3 of 4 scenarios") || strings.Count(out.String(), "below minimum") != 3 {
			t.Fatalf("%s: %v %s", flag, err, out.String())
		}
	}
	responses["/v1/status"] = `{"peers":["a:1"],"caught_up":false}`
	if err := run(); err == nil || out.Len() != 0 {
		t.Fatal("accepted stale voters")
	}
}
