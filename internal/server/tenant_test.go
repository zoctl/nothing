package server

import (
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/node"
	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

var tenantImage = "example.com/project/run@sha256:" + strings.Repeat("a", 64)

func tenantConfig() Config {
	c := Config{Audit: true, Namespaces: Namespaces{}, Workers: Workers{}}
	for i, name := range []string{"red", "blue"} {
		ip := fmt.Sprintf("10.0.0.%d", i+20)
		c.Workers[name] = Worker{TokenSHA256: tokenHash(workerPrefix + strings.Repeat(name[:1], 64)), Address: ip + ":4650", IP: ip, CPU: 1000, Memory: 512, OS: "linux", Arch: "arm64", Runtimes: []string{"containerd"}}
		c.Namespaces[name] = ServiceNamespace{Services: []string{name}, MaxCPU: 200, MaxMemory: 128, MaxReplicas: 2, Isolation: &Tenant{Workers: []string{name}, Images: []string{tenantImage}, Secrets: []string{name}, Configs: []string{name}, Jobs: []string{name + "-job"}}}
	}
	return c
}

func TestTenantPolicy(t *testing.T) {
	for _, change := range []func(*Tenant){
		func(p *Tenant) { p.Workers = []string{"unknown"} },
		func(p *Tenant) { p.Workers = []string{"red"} },
		func(p *Tenant) { p.Images = []string{"example.com/image:latest"} },
		func(p *Tenant) { p.Secrets = []string{"red"} },
		func(p *Tenant) { p.Configs = []string{"red"} },
		func(p *Tenant) { p.Jobs = []string{"red-job"} },
		func(p *Tenant) { p.Jobs = []string{"generated-0"} },
		func(p *Tenant) { p.Secrets = []string{CASecret} },
	} {
		c := tenantConfig()
		change(c.Namespaces["blue"].Isolation)
		if _, err := c.tenantPolicy(); err == nil {
			t.Fatal("invalid tenant policy accepted")
		}
	}
}

func tenantDoc(kind, id string) string {
	return fmt.Sprintf(`kind: %s
name: %s
spec:
  run: {image: %s, runtime: containerd, user: "65532:65532"}
  resources: {cpu: 100, memory: 64, limit: {cpu: 100}}
`, kind, id, tenantImage)
}

func TestTenantAPI(t *testing.T) {
	cfg := tenantConfig()
	cfg.OperatorRolesFile = filepath.Join(t.TempDir(), "roles")
	replaceWorkerKeys(t, cfg.OperatorRolesFile, "role release admin/blue\n"+opsBinding)
	ss, _ := testServers(t, 3, "https", cfg)
	s, f := leader(t, ss)
	cred, err := NamespaceAdminToken(tok, "ops", "blue", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	const base = "https://example.com/v1/namespaces/blue"
	const apply = base + "/apply"
	svc := tenantDoc("Service", "blue")
	job := tenantDoc("Job", "blue-job")
	ref := `  env: {A: "${secret.blue.key}", B: "${config.blue.value}"}` + "\n"
	for _, bad := range []string{strings.Replace(ref, "secret.blue", "secret.red", 1), strings.Replace(ref, "config.blue", "config.unknown", 1), "  every: true\n", "  placement: {nodes: {team: red}}\n", "  labels: {service: red}\n", "  ports: [{name: http}]\n", "  sidecars: [{name: extra, exec: foo}]\n"} {
		for _, suffix := range []string{"?dry=1", ""} {
			r := call(t, f, "POST", apply+suffix, cred, svc+"---\n"+job+bad)
			if r.Code != 400 || !strings.Contains(r.Body.String(), "isolation") {
				t.Fatalf("%s: %d %s", bad, r.Code, r.Body)
			}
		}
	}
	for _, bad := range []string{strings.Replace(svc, "65532:65532", "0", 1), strings.Replace(svc, tenantImage, "example.com/b:latest", 1), strings.Replace(svc, "limit: {cpu: 100}", "limit: {cpu: 200}", 1), "kind: Service\nname: blue\nspec: {run: {exec: other}}", tenantDoc("Job", "outside") + ref} {
		if r := call(t, s, "POST", "/v1/apply", tok, bad); r.Code != 400 || !strings.Contains(r.Body.String(), "isolation") {
			t.Fatalf("%d %s", r.Code, r.Body)
		}
	}
	if len(s.list("Service")) != 0 {
		t.Fatal("partial apply")
	}
	results(t, call(t, f, "POST", apply, cred, svc+ref+"---\n"+job))
	results(t, call(t, s, "POST", "/v1/apply", tok, tenantDoc("Job", "red-job")))
	if r := call(t, s, "POST", apply, cred, svc+"  replicas: 2\n"); r.Code != 400 || !strings.Contains(r.Body.String(), "quota") {
		t.Fatalf("shared quota: %d %s", r.Code, r.Body)
	}
	for _, path := range []string{base + "/objects/Job/red-job", base + "/objects/Config/blue", base + "/objects/Instance", base + "/objects/Secret", "https://example.com/v1/objects/Job"} {
		if r := call(t, s, "GET", path, cred, nil); r.Code != 401 {
			t.Fatal(path, r.Code)
		}
	}
	for _, path := range []string{"/objects/Job", "/objects/Job/blue-job"} {
		r := call(t, s, "GET", base+path, cred, nil)
		if r.Code != 200 || strings.Contains(r.Body.String(), "red-job") || !strings.Contains(r.Body.String(), "blue-job") {
			t.Fatalf("%d %s", r.Code, r.Body)
		}
	}
	// A worker's capability is checked on each watch, not just at enrollment.
	worker := workerPrefix + strings.Repeat("b", 64)
	const watch = "https://example.com/v1/watch"
	if r := call(t, s, "GET", watch, worker, nil); r.Code != 403 {
		t.Fatal(r.Code)
	}
	if r := call(t, s, "POST", "https://example.com/v1/nodes/blue/heartbeat", worker, node.Heartbeat{Status: spec.NodeStatus{Limits: []string{"cpu", "memory"}}}); r.Code != 200 {
		t.Fatal(r.Code, r.Body)
	}
	deadline := time.Now().Add(5 * time.Second)
	var index uint64
	for time.Now().Before(deadline) {
		r := call(t, s, "GET", fmt.Sprintf("%s?sandbox=1&index=%d&wait=1s", watch, index), worker, nil)
		var view node.Watch
		if r.Code != 200 || json.Unmarshal(r.Body.Bytes(), &view) != nil {
			t.Fatal(r.Code, r.Body)
		}
		index = view.Index
		seen := map[string]bool{}
		for _, o := range view.Objects {
			if o.Kind != "Instance" {
				continue
			}
			in, e := spec.Decode[spec.InstanceSpec, spec.InstanceStatus](o)
			if e != nil || in.Spec.Tenant != "blue" || in.Spec.Node != "blue" {
				t.Fatal(o.Ref(), e)
			}
			seen[in.Owner] = true
		}
		if len(seen) == 2 && seen["Service/blue"] && seen["Job/blue-job"] {
			return
		}
	}
	t.Fatal("tenant instances not placed")
}

func TestInfrastructureSources(t *testing.T) {
	p, err := tenantConfig().tenantPolicy()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ kind, body string }{{"Route", `{"backendTLS":"blue"}`}, {"Pool", `{"aws":{"secret":"blue"}}`}, {"Pool", `{"gcp":{"secret":"blue"}}`}} {
		for _, name := range []string{"blue", "external"} {
			o := &spec.Object{Meta: spec.Meta{Kind: tc.kind, Name: "example"}, Spec: json.RawMessage(strings.ReplaceAll(tc.body, "blue", name))}
			if e := p.check(&store.Batch{Ops: []store.Op{store.Put(o)}}); (e != nil) != (name == "blue") {
				t.Errorf("%s %s: %v", tc.kind, name, e)
			}
		}
	}
}

func TestTenantAssignment(t *testing.T) {
	c := tenantConfig()
	p, err := c.tenantPolicy()
	if err != nil {
		t.Fatal(err)
	}
	docs, err := spec.ParseYAML([]byte(tenantDoc("Service", "blue")))
	if err != nil {
		t.Fatal(err)
	}
	var svc spec.ServiceSpec
	if err = json.Unmarshal(docs[0].Spec, &svc); err != nil {
		t.Fatal(err)
	}
	s := &Server{store: store.New(), cfg: c, tenants: p}
	for i, pair := range [][2]string{{"blue", "blue"}, {"red", "blue"}, {"blue", "red"}, {"blue", ""}, {"", "blue"}} {
		in := spec.Instance{Meta: spec.Meta{Kind: "Instance", Name: fmt.Sprintf("i-%d", i), Owner: "Service/blue"}, Spec: spec.InstanceSpec{Node: pair[0], Tenant: pair[1], Template: svc.Template, Desired: spec.DesiredRun}}
		op := store.Put(in.Object())
		if e := p.check(&store.Batch{Ops: []store.Op{op}}); (e == nil) != (i == 0) {
			t.Fatal(i, e)
		}
		if err := guardWrite(s.store, op); err != nil {
			t.Fatal(err)
		}
	}
	if got := s.workerObjects("blue", ""); len(got) != 1 || got[0].Name != "i-0" {
		t.Fatal("stale projection")
	}
}

func TestTenantSourcesOffAgentWatch(t *testing.T) {
	p, err := tenantConfig().tenantPolicy()
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{store: store.New(), tenants: p, watched: make(map[string]*watched)}
	for _, name := range []string{"blue", "shared"} {
		if err := guardWrite(s.store, store.Put(&spec.Object{Meta: spec.Meta{Kind: spec.KindConfig, Name: name}, Spec: json.RawMessage(`{"data":{"key":"value"}}`)})); err != nil {
			t.Fatal(err)
		}
	}
	full, index := s.watchPart(spec.KindConfig)
	for _, asked := range []uint64{0, 1} {
		w := httptest.NewRecorder()
		s.watchDelta(w, []string{spec.KindConfig}, asked, index)
		for _, out := range []string{string(full), w.Body.String()} {
			if strings.Contains(out, "blue") || !strings.Contains(out, "shared") {
				t.Fatal(out)
			}
		}
	}
}
