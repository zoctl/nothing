package main

import (
	"bytes"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/zoctl/nothing/internal/api"
)

func TestNamespaceCommands(t *testing.T) {
	const base = "/v1/namespaces/blue"
	var calls []string
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls = append(calls, r.Method+" "+r.URL.RequestURI())
		if r.URL.Path == base+"/objects/Service/web" {
			fmt.Fprint(w, `{"kind":"Service","name":"web"}`)
		} else {
			fmt.Fprint(w, "[]")
		}
	})
	c := &api.Client{Addrs: []string{"https://example.com"}, HTTP: &http.Client{Transport: handlerTransport{h}}}
	ctx := t.Context()
	var out bytes.Buffer
	path := filepath.Join(t.TempDir(), "manifest.yaml")
	if err := os.WriteFile(path, []byte("kind: Service\nname: web\nspec: {run: {exec: web}}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := apply(ctx, &out, c, []string{path}, true, []string{"blue"}); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{{"services", "-n", "blue", "-l", "team=a"}, {"-n", "blue", "svc", "web", "-o", "json"}, {"jobs", "-n", "blue"}} {
		if err := get(ctx, &out, c, args); err != nil {
			t.Fatal(err)
		}
	}
	want := []string{"POST " + base + "/apply?dry=1", "GET " + base + "/objects/Service?selector=team%3Da&index=0&wait=5m", "GET " + base + "/objects/Service/web?index=0&wait=5m", "GET " + base + "/objects/Job?selector=&index=0&wait=5m"}
	if fmt.Sprint(calls) != fmt.Sprint(want) {
		t.Fatal(calls)
	}
	for _, args := range [][]string{{"-n", "blue"}, {"services", "-n="}, {"services", "-n", "blue", "-n", "red"}, {"secrets", "-n", "blue"}, {"svc", "..", "-n", "blue"}, {"svc", "-n", "../blue"}} {
		if get(ctx, &out, c, args) == nil {
			t.Fatal(args)
		}
	}
	if err := os.WriteFile(path, []byte("kind: Config\nname: web\nspec: {data: {a: b}}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if apply(ctx, &out, c, []string{path}, false, []string{"blue"}) == nil {
		t.Fatal("sent non-Service")
	}
	c.Addrs = append(c.Addrs, "http://example.com")
	if get(ctx, &out, c, []string{"svc", "-n", "blue"}) == nil || len(calls) != len(want) {
		t.Fatal("unexpected requests", calls)
	}
}
