package main

import (
	"bytes"
	"crypto/sha256"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/server"
	"github.com/zoctl/nothing/internal/spec"
)

func TestCanaryCutoverTable(t *testing.T) {
	r := &spec.Route{Meta: spec.Meta{Kind: spec.KindRoute, Name: "web", Version: 41, Generation: 2}}
	r.Spec.Service, r.Spec.CanaryService = "web", "next"
	r.Spec.CanarySteps = []spec.CanaryStep{{Weight: 100, Manual: true, Observe: spec.Duration(time.Second)}}
	r.Spec.CanaryMetrics = &spec.CanaryMetrics{}
	r.Status = spec.RouteStatus{Phase: "verifying", Generation: 2, Awaiting: 100, Backends: "next"}
	var out bytes.Buffer
	if err := table(&out, r.Kind, "NAME", []*spec.Object{r.Object()}); err != nil || !strings.Contains(out.String(), "0% next (verifying) approve 100% at version 41") {
		t.Fatal(out.String(), err)
	}
	r.Status.Awaiting, r.Status.Weight = 0, 100
	out.Reset()
	if err := table(&out, r.Kind, "NAME", []*spec.Object{r.Object()}); err != nil || !strings.Contains(out.String(), "100% next (verifying)") || strings.Contains(out.String(), "approve") {
		t.Fatal(out.String(), err)
	}
}

func TestCanaryCutoverApproval(t *testing.T) {
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.Path != "/v1/routes/split/promote/41/100" {
			t.Errorf("unexpected %s %s", r.Method, r.URL)
		}
		w.Write([]byte(`{"weight":100}`))
	})
	c := &api.Client{Addrs: []string{"http://cluster"}, HTTP: &http.Client{Transport: handlerTransport{h}}}
	var out bytes.Buffer
	err := promote(t.Context(), &out, c, []string{"split", "-version", "41", "-weight", "100"})
	if err != nil || out.String() != "Route/split approved for 100% traffic; check status with nothing get routes\n" {
		t.Fatal(err, out.String())
	}
}

func TestStagePromoterCLI(t *testing.T) {
	t.Setenv("NOTHING_CONFIG", t.TempDir()+"/missing")
	t.Setenv("NOTHING_CACERT", "")
	t.Setenv("NOTHING_TOKEN", "test-key")
	var out bytes.Buffer
	digest := strings.Repeat("a", 64)
	for _, bad := range []string{"bad", strings.ToUpper(digest), digest + " -route web", digest + " -run workflow/build/1/2"} {
		if mintPromoter(t.Context(), &out, strings.Fields("mint -stage "+bad+" release")) == nil || out.Len() != 0 {
			t.Fatal("bad stage scope")
		}
	}
	if err := mintPromoter(t.Context(), &out, []string{"mint", "-stage", digest, "release"}); err != nil || !strings.HasPrefix(out.String(), server.PromoterPrefix) {
		t.Fatal("mint stage", err)
	}
}

func TestNamespaceDeployCLI(t *testing.T) {
	t.Setenv("NOTHING_CONFIG", t.TempDir()+"/missing")
	t.Setenv("NOTHING_CACERT", "")
	t.Setenv("NOTHING_TOKEN", "test-key")
	var out bytes.Buffer
	const raw = "kind: Service\nname: web\nspec: {run: {exec: next}}\n"
	scope := fmt.Sprintf("blue/web/1/2/%x", sha256.Sum256([]byte(raw)))
	for _, bad := range []string{scope + "a", strings.ToUpper(scope), strings.Replace(scope, "/1/", "/0/", 1), scope + " -scale blue/web/1/2/3"} {
		if mintPromoter(t.Context(), &out, strings.Fields("mint -deploy "+bad+" release")) == nil || out.Len() != 0 {
			t.Fatal("invalid deploy accepted")
		}
	}
	if err := mintPromoter(t.Context(), &out, []string{"mint", "-deploy", scope, "release"}); err != nil {
		t.Fatal(err)
	}
	calls := 0
	h := server.Auth("test-key", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		var b []byte
		if r.URL.Path != "/v1/deploy/"+scope || json.NewDecoder(r.Body).Decode(&b) != nil || string(b) != raw {
			t.Fatal("wrong deploy")
		}
		w.Write([]byte(`{"ref":"Service/web","action":"changed","generation":2}`))
	}))
	tr := handlerTransport{http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { r.TLS = &tls.ConnectionState{}; h.ServeHTTP(w, r) })}
	c := &api.Client{Token: strings.TrimSpace(out.String()), Addrs: []string{"https://cluster", "http://other"}, HTTP: &http.Client{Transport: tr}}
	out.Reset()
	file := t.TempDir() + "/service.yaml"
	args := []string{"-f", file, scope}
	try := func(text string) error {
		if err := os.WriteFile(file, []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
		return deployService(t.Context(), &out, c, args)
	}
	if try(raw) == nil {
		t.Fatal("plain fallback allowed")
	}
	c.Addrs = c.Addrs[:1]
	if try(raw+"\n") == nil || calls != 0 {
		t.Fatal("sent an unapproved deployment")
	}
	if err := try(raw); err != nil || calls != 1 || out.String() != "deployed Service/web generation 2\n" {
		t.Fatal("deployment failed", err)
	}
}

func TestNamespaceAdminCLI(t *testing.T) {
	t.Setenv("NOTHING_CONFIG", t.TempDir()+"/missing")
	t.Setenv("NOTHING_CACERT", "")
	t.Setenv("NOTHING_TOKEN", "test-key")
	var out bytes.Buffer
	for _, args := range []string{"mint ops", "mint -n blue -n red ops", "mint -n ../ ops", "mint -n blue bad/name", "mint -n blue -ttl 16m ops", "mint -n blue -ttl 1.5s ops"} {
		if dispatch(t.Context(), &out, "admin", strings.Fields(args)) == nil || out.Len() != 0 {
			t.Fatal("accepted", args)
		}
	}
	if err := dispatch(t.Context(), &out, "admin", strings.Fields("mint -n blue -ttl 5m ops")); err != nil {
		t.Fatal(err)
	}
	cred := strings.TrimSpace(out.String())
	if !strings.HasPrefix(cred, api.NamespaceAdminPrefix+"ops.") {
		t.Fatal("wrong credential format")
	}
	out.Reset()
	t.Setenv("NOTHING_TOKEN", cred)
	for _, args := range [][]string{{"-run", "build"}, {"-scrape"}} {
		if dispatch(t.Context(), &out, "token", args) == nil || out.Len() != 0 {
			t.Fatal("derived credentials from a namespace grant")
		}
	}
	calls := 0
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Header.Get("Authorization") != "Bearer "+cred || r.Method != "GET" || r.URL.Path != "/v1/namespaces/blue/objects/Service" || r.URL.Query().Get("index") != "0" {
			t.Fatal("unexpected request")
		}
		fmt.Fprint(w, "[]")
	})
	c := &api.Client{Token: cred, Addrs: []string{"https://cluster", "http://other"}, HTTP: &http.Client{Transport: handlerTransport{h}}}
	if c.Do(t.Context(), "POST", "/v1/apply", nil, nil) == nil || calls != 0 {
		t.Fatal("allowed mixed endpoints")
	}
	c.Addrs = c.Addrs[:1]
	args := strings.Fields("services -n blue -o json")
	if get(t.Context(), &out, c, append(args, "-w")) == nil || calls != 0 {
		t.Fatal("allowed watch")
	}
	if err := get(t.Context(), &out, c, args); err != nil || calls != 1 {
		t.Fatal("get", err, calls)
	}
}

func TestNamespaceScaleCLI(t *testing.T) {
	t.Setenv("NOTHING_CONFIG", t.TempDir()+"/missing")
	t.Setenv("NOTHING_CACERT", "")
	t.Setenv("NOTHING_TOKEN", "test-key")
	var out bytes.Buffer
	for _, bad := range []string{"blue/web/1/2/03", "blue/web/1/2/-1", "blue/../1/2/1", "blue/web/1/0/1", "blue/web/1/2/3 -run workflow/build/1/2"} {
		if mintPromoter(t.Context(), &out, strings.Fields("mint -scale "+bad+" oncall")) == nil || out.Len() != 0 {
			t.Fatal("accepted invalid scale")
		}
	}
	const scope = "blue/web/1/2/3"
	if err := mintPromoter(t.Context(), &out, []string{"mint", "-scale", scope, "oncall"}); err != nil {
		t.Fatal(err)
	}
	called := false
	h := server.Auth("test-key", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		if r.URL.Path != "/v1/scale/"+scope || r.Method != "POST" {
			t.Fatal("wrong request")
		}
		w.Write([]byte(`{"replicas":3}`))
	}))
	tr := handlerTransport{http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { r.TLS = &tls.ConnectionState{}; h.ServeHTTP(w, r) })}
	c := &api.Client{Token: strings.TrimSpace(out.String()), Addrs: []string{"https://cluster", "http://other"}, HTTP: &http.Client{Transport: tr}}
	out.Reset()
	if scaleService(t.Context(), &out, c, []string{scope}) == nil || called {
		t.Fatal("allowed plain fallback")
	}
	c.Addrs = c.Addrs[:1]
	if err := scaleService(t.Context(), &out, c, []string{scope}); err != nil || !called || out.String() != "scaled "+scope+"\n" {
		t.Fatal("scale failed", err)
	}
}

func TestRollbackPromoterCLI(t *testing.T) {
	t.Setenv("NOTHING_CONFIG", t.TempDir()+"/missing")
	t.Setenv("NOTHING_CACERT", "")
	const key = "local-test-key"
	t.Setenv("NOTHING_TOKEN", key)
	var out bytes.Buffer
	for _, args := range []string{
		"mint -rollback secret/web/7/20/3 ops",
		"mint -rollback service/web/7/20/3 -version 0 ops",
		"mint -rollback= -route web -version 20 -weight 3 ops",
	} {
		if mintPromoter(t.Context(), &out, strings.Fields(args)) == nil || out.Len() != 0 {
			t.Fatal("accepted", args)
		}
	}
	if err := mintPromoter(t.Context(), &out, []string{"mint", "-rollback", "service/web/7/20/3", "ops"}); err != nil {
		t.Fatal(err)
	}
	cred := strings.TrimSuffix(out.String(), "\n")
	if !strings.HasPrefix(cred, server.PromoterPrefix) || strings.Contains(cred, key) {
		t.Fatal("expected only a rollback credential")
	}
	out.Reset()
	calls := 0
	h := server.Auth(key, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"ref":"Service/web","generation":5}`))
	}))
	tr := handlerTransport{http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		r.TLS = &tls.ConnectionState{}
		h.ServeHTTP(w, r)
	})}
	c := &api.Client{Token: cred, Addrs: []string{"https://cluster", "http://other"}, HTTP: &http.Client{Transport: tr}}
	args := strings.Fields("service web -uid 7 -version 20 -to 3")
	if rollback(t.Context(), &out, c, args) == nil || calls != 0 {
		t.Fatal("accepted mixed schemes")
	}
	c.Addrs = c.Addrs[:1]
	if rollback(t.Context(), &out, c, args[:2]) == nil || calls != 0 {
		t.Fatal("sent unpinned rollback")
	}
	if err := rollback(t.Context(), &out, c, args); err != nil || out.String() != "Service/web rolled back, now generation 5\n" || calls != 1 {
		t.Fatal("delegated rollback failed", err)
	}
}

func TestWorkflowStartPromoterCLI(t *testing.T) {
	t.Setenv("NOTHING_CONFIG", t.TempDir()+"/missing")
	t.Setenv("NOTHING_CACERT", "")
	const key = "local-test-key"
	t.Setenv("NOTHING_TOKEN", key)
	var out bytes.Buffer
	for _, scope := range []string{"workflow/build/7/20 -route web", "workflow/build/7/20 -rollback=", "workflow/build/7", "workflow/build/0/20", "workflow/build/7/020", "workflow/../7/20"} {
		if mintPromoter(t.Context(), &out, strings.Fields("mint -run "+scope+" ops")) == nil || out.Len() != 0 {
			t.Fatal("accepted", scope)
		}
	}
	if err := mintPromoter(t.Context(), &out, strings.Fields("mint -run workflow/build/7/20 ops")); err != nil {
		t.Fatal(err)
	}
	cred := strings.TrimSpace(out.String())
	out.Reset()
	calls := 0
	h := server.Auth(key, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/workflows/build/run/7/20" || r.Header.Get("X-Nothing-By") != "promoter ops" {
			t.Fatal("wrong start or actor")
		}
		if r.URL.Host == "old" {
			w.WriteHeader(404)
			return
		}
		w.Write([]byte(`{"run":"build-1"}`))
	}))
	tr := handlerTransport{http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		r.TLS = &tls.ConnectionState{}
		h.ServeHTTP(w, r)
	})}
	c := &api.Client{Token: cred, Addrs: []string{"https://cluster", "http://other"}, HTTP: &http.Client{Transport: tr}}
	const args = "build -uid 7 -version 20"
	run := func(args string) error { return runCmd(t.Context(), &out, c, strings.Fields(args)) }
	if run(args) == nil || calls != 0 {
		t.Fatal("accepted mixed schemes")
	}
	c.Addrs = []string{"https://old"}
	for _, bad := range []string{"build", "build -uid 7", "build -version 20", args + " -i ref=other", args + " -p 0", args + " -k key", args + " -f"} {
		if run(bad) == nil || calls != 0 {
			t.Fatal("sent", bad)
		}
	}
	if err := run(args); !api.IsNotFound(err) || calls != 1 || out.Len() != 0 {
		t.Fatal("expected 404 without fallback", err, calls)
	}
	c.Addrs = []string{"https://cluster"}
	if err := run(args); err != nil || calls != 2 || out.String() != "Run/build-1 created\n" {
		t.Fatal("delegated start failed", err, calls)
	}
}

func TestPromoterCLI(t *testing.T) {
	t.Setenv("NOTHING_CONFIG", t.TempDir()+"/missing")
	t.Setenv("NOTHING_CACERT", "")
	const key = "local-test-key"
	t.Setenv("NOTHING_TOKEN", key)
	var out bytes.Buffer
	args := []string{"mint", "-route", "split", "-version", "41", "-weight", "25", "release"}
	if err := mintPromoter(t.Context(), &out, args); err != nil {
		t.Fatal(err)
	}
	cred := strings.TrimSuffix(out.String(), "\n")
	if !strings.HasPrefix(cred, server.PromoterPrefix) || strings.Contains(cred, key) {
		t.Fatal("expected only a promotion credential")
	}
	out.Reset()
	h := server.Auth(key, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) }))
	tr := handlerTransport{http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Scheme == "https" {
			r.TLS = &tls.ConnectionState{}
		}
		h.ServeHTTP(w, r)
	})}
	c := &api.Client{Token: cred, Addrs: []string{"https://cluster", "http://other"}, HTTP: &http.Client{Transport: tr}}
	promoteArgs := []string{"split", "-version", "41", "-weight", "25"}
	if promote(t.Context(), &out, c, promoteArgs) == nil {
		t.Fatal("accepted mixed schemes")
	}
	c.Addrs = c.Addrs[:1]
	if err := promote(t.Context(), &out, c, promoteArgs); err != nil || out.String() != "Route/split promoted to 25%\n" {
		t.Fatal("delegated promotion failed", err)
	}
	out.Reset()
	for _, bad := range []string{"", cred} {
		t.Setenv("NOTHING_TOKEN", bad)
		if mintPromoter(t.Context(), &out, args) == nil || out.Len() != 0 {
			t.Fatal("minted from invalid credential")
		}
	}
}
