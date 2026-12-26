package web

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/spec"
)

func TestGitDrift(t *testing.T) {
	const path = "/git-drift"
	head, prev := strings.Repeat("a", 40), strings.Repeat("b", 64)
	want, err := spec.ParseYAML([]byte(`kind: Service
name: web
labels: {gitset: prod, private: desired}
spec:
  run: {exec: start, env: {private: desired}}
  replicas: 2
---
kind: Config
name: settings
labels: {gitset: prod}
spec: {data: {private: desired}}
`))
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"missing", "same", "source", "taken"} {
		o := want[1].Clone()
		o.Name = name
		want = append(want, o)
	}
	var h http.Handler
	var reads int
	var errRead error
	source := &GitSource{Set: "prod", Read: func(context.Context) (string, []*spec.Object, error) {
		reads++
		if reads == 1 && get(h, path).Code != 429 {
			t.Fatal("overlapping comparison")
		}
		return head, want, errRead
	}}
	live := map[string]string{
		"/v1/status":          `{"caught_up":true}`,
		"/v1/objects/Service": `[{"kind":"Service","name":"web","uid":1,"version":2,"labels":{"gitset":"prod"},"gitHold":true,"gitCommit":"` + prev + `","spec":{"run":{"exec":"start","env":{"private":"existing"}},"replicas":3},"status":{"message":"private"}}]`,
		"/v1/objects/Config": `[
			{"kind":"Config","name":"other-private","uid":1,"version":2,"spec":{}},
			{"kind":"Config","name":"taken","uid":2,"version":2,"labels":{"gitset":"private"},"spec":{}},
			{"kind":"Config","name":"same","uid":3,"version":3,"labels":{"gitset":"prod"},"gitCommit":"` + head + `","spec":{"data":{"private":"desired"}}},
			{"kind":"Config","name":"settings","uid":4,"version":4,"labels":{"gitset":"prod"},"spec":{"data":{"private":"existing"}}},
			{"kind":"Config","name":"extra","uid":5,"version":5,"labels":{"gitset":"prod"},"spec":{}},
			{"kind":"Config","name":"source","uid":6,"version":6,"labels":{"gitset":"prod"},"spec":{"data":{"private":"desired"}}}
		]`,
		"/v1/objects/Route": "[]", "/v1/objects/Schedule": "[]", "/v1/objects/Workflow": "[]",
	}
	var calls int
	transport := fake(func(r *http.Request) *http.Response {
		calls++
		text, ok := live[r.URL.RequestURI()]
		if !ok || r.Method != "GET" || r.Body != nil {
			t.Fatal("unexpected Git comparison request")
		}
		if text == "" {
			return answer(403, `{"error":"private"}`)
		}
		return answer(200, text)
	})
	if get(testHandler(transport), path).Code != 404 {
		t.Fatal("enabled by default")
	}
	h = handler(&api.Client{Addrs: []string{"https://one.example.com"}, HTTP: &http.Client{Transport: transport}}, origin, Sources{Git: source})
	check := func(url string, code int) string {
		t.Helper()
		w := get(h, url)
		text := w.Body.String()
		if w.Code != code || w.Header().Get("Cache-Control") != "no-store" || strings.Contains(text, "private") || strings.Contains(text, "desired") || strings.Contains(text, "existing") || (code != 200 && strings.Contains(text, head)) {
			t.Fatalf("incorrect or unredacted comparison: HTTP %d, want %d", w.Code, code)
		}
		return text
	}
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, path, nil)
	req.Header.Set("Origin", origin)
	req.Header.Set("Content-Type", "application/json")
	h.ServeHTTP(w, req)
	if w.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST: %d", w.Code)
	}
	check(path+"?repo=another", 400)
	if calls != 0 || reads != 0 {
		t.Fatal("read before validation")
	}
	var got gitComparison
	if json.Unmarshal([]byte(check(path, 200)), &got) != nil || got.Commit != head || got.Set != "prod" || got.Time.IsZero() || got.Matching != 1 || calls != len(live) || reads != 1 {
		t.Fatal("wrong comparison summary")
	}
	var rows []string
	for _, d := range got.Differences {
		rows = append(rows, d.Object+": "+d.Result)
	}
	if !slices.Equal(rows, []string{"Config/extra: Orphan", "Config/missing: Missing from cluster", "Config/settings: Changed", "Config/source: Source only", "Config/taken: Ownership conflict", "Service/web: Changed"}) {
		t.Fatal("wrong Git differences")
	}
	web := got.Differences[5]
	if !web.Held || web.Recorded != prev || !slices.Equal(web.Fields, []string{"labels", "spec.run.env", "spec.replicas"}) || !slices.Equal(got.Differences[2].Fields, []string{"spec.data"}) {
		t.Fatal("wrong fields or hold")
	}
	if got.GitHub != nil {
		t.Fatal("GitHub links enabled by default")
	}
	source.ShowValues = true
	if json.Unmarshal([]byte(check(path, 200)), &got) != nil || !slices.Equal(got.Differences[5].Fields, []string{"labels", "spec.run.env", "spec.replicas (live: 3, Git: 2)"}) {
		t.Fatal("missing replica diff or exposed other values")
	}
	source.GitHub = &GitHubLinks{Repo: "org/project", Base: "main", Dir: "env/prod"}
	if json.Unmarshal([]byte(check(path, 200)), &got) != nil || got.GitHub == nil || *got.GitHub != *source.GitHub {
		t.Fatal("missing GitHub links")
	}
	live["/v1/objects/Workflow"] = ""
	check(path, 403)
	live["/v1/objects/Workflow"] = "null"
	check(path, 502)
	live["/v1/status"] = `{"caught_up":false}`
	check(path, 502)
	calls = 0
	want[0].Labels["gitset"] = "private"
	check(path, 502)
	errRead = errors.New("private")
	check(path, 502)
	if calls != 0 {
		t.Fatal("invalid source triggered cluster read")
	}
}

func TestGitDriftReadServer(t *testing.T) {
	var reads int
	source := &GitSource{Set: "prod", Read: func(context.Context) (string, []*spec.Object, error) {
		reads++
		objs, err := spec.ParseYAML([]byte("kind: Config\nname: app\nlabels: {gitset: prod}\n"))
		return strings.Repeat("a", 40), objs, err
	}}
	client := &api.Client{Addrs: []string{"https://one.example.com", "https://two.example.com"}, HTTP: &http.Client{Transport: fake(func(r *http.Request) *http.Response {
		return answer(200, `[]`)
	})}}
	h := handler(client, origin, Sources{Git: source})
	if w := get(h, "/state"); w.Code != 200 || !strings.Contains(w.Body.String(), `"gitset":"prod"`) || reads != 0 {
		t.Fatal("state must advertise the set without reading Git")
	}
	client.HTTP.Transport = fake(func(r *http.Request) *http.Response {
		if r.URL.Path == "/v1/status" {
			if r.Host == "one.example.com" {
				return answer(200, `{"caught_up":false}`)
			}
			return answer(200, `{"caught_up":true}`)
		}
		if r.Host != "two.example.com" {
			t.Fatal("mixed inventories")
		}
		if r.URL.Path == "/v1/objects/Config" {
			return answer(503, "private")
		}
		return answer(200, `[]`)
	})
	if w := get(h, "/git-drift"); w.Code != 503 || strings.Contains(w.Body.String(), "private") || reads != 1 {
		t.Fatal("must fail the entire comparison on mid-read server loss")
	}
}

func TestGitFields(t *testing.T) {
	for _, tc := range []struct{ kind, git, live, fields string }{
		{"Service", `{"run":{"exec":"test"},"env":{"a":"1","b":"2"}}`, `{"env":{"b":"2","a":"1"},"run":{"exec":"test"}}`, ""},
		{"Service", `{"run":{"exec":"x"},"replicas":2}`, `{"run":{"image":"x"}}`, "spec.run.exec (Git only),spec.run.image (live only),spec.replicas (Git only)"},
		{"Route", `{"limits":{"maxInFlight":3}}`, `{"limits":{"maxInFlight":2}}`, "spec.limits.maxInFlight"},
		{"Service", `{"replicas":9007199254740992}`, `{"replicas":9007199254740993}`, "spec.replicas"},
		{"Workflow", `{"jobs":{"private":{}}}`, `{"jobs":{}}`, "spec.jobs"},
		{"Schedule", `{"job":{"run":{"args":["private"]}}}`, `{"job":{"run":{"args":[]}}}`, "spec.job.run.args"},
		{"Config", `{}`, `{"private":"unexpected"}`, "spec"},
	} {
		o := &spec.Object{Meta: spec.Meta{Kind: tc.kind}, Spec: json.RawMessage(tc.git)}
		fields, err := gitFields(o, json.RawMessage(tc.live), nil, false)
		if err != nil || strings.Join(fields, ",") != tc.fields {
			t.Errorf("%s: %v, %v", tc.kind, fields, err)
		}
	}
}

func TestGitPolicyDiff(t *testing.T) {
	for _, tc := range []struct{ kind, git, live, fields string }{
		{"Service", `{"resources":{"cpu":500,"limit":{"memory":128}},"stable":true}`, `{"resources":{"cpu":250,"limit":{"memory":256}},"stable":false}`,
			"spec.resources.cpu (live: 250, Git: 500);spec.resources.limit.memory (live: 256, Git: 128);spec.stable (live: false, Git: true)"},
		{"Service", `{"rollout":{"guard":{"timeout":"1m0s"}}}`, `{"rollout":{"guard":{"timeout":"private"}}}`, "spec.rollout.guard.timeout"},
		{"Route", `{"limits":{"backendTimeout":"5s","maxInFlight":20}}`, `{"limits":{"backendTimeout":"1s","maxInFlight":2147483648}}`,
			"spec.limits.maxInFlight;spec.limits.backendTimeout (live: 1s, Git: 5s)"},
		{"Schedule", `{"suspend":true}`, `{"keep":2}`, "spec.keep (live: 2, Git: unset);spec.suspend (live: unset, Git: true)"},
		{"Workflow", `{"inputs":{"parallel":42},"parallel":3}`, `{"inputs":{"parallel":11},"parallel":1}`, "spec.inputs;spec.parallel (live: 1, Git: 3)"},
		{"Config", `{"data":{"replicas":17}}`, `{"data":{"replicas":23}}`, "spec.data"},
		{"Service", `{"run":{"exec":123},"replicas":2}`, `{"run":{"exec":456},"replicas":"private"}`, "spec.run.exec;spec.replicas"},
		{"Service", `{"replicas":1}`, `{"replicas":3,"unknown":42}`, "spec"},
		{"Service", `{"replicas":null}`, `{}`, "spec.replicas (Git only)"},
	} {
		o := &spec.Object{Meta: spec.Meta{Kind: tc.kind}, Spec: json.RawMessage(tc.git)}
		fields, err := gitFields(o, json.RawMessage(tc.live), nil, true)
		if err != nil || strings.Join(fields, ";") != tc.fields {
			t.Errorf("%s: %v, %v", tc.kind, fields, err)
		}
	}
}
func TestGitDriftView(t *testing.T) {
	testViews(t, `
const assert = require("node:assert/strict");
const web = {kind:"Service", name:"web", labels:{gitset:"prod"}, spec:{}};
objects.set(ref(web), web);
assert.doesNotMatch(overview()+detail(web), /Git drift/);
state.gitset = "prod";
assert.match(overview(), /Git drift/);
assert.match(detail(web), /Git drift/);
assert.doesNotMatch(detail({...web,labels:{gitset:"dev"}}), /Git drift/);
const body = driftView({gitset:"<prod>", commit:"<sha>", matching:2, differences:[{object:"Service/web",result:"Changed",held:true,fields:["<field>","spec.replicas (live: 3, Git: 2)"],recorded:"<old>"}]});
assert.match(body, /&#62;<\/small><small class="sub">spec\.replicas \(live: 3, Git: 2\)<\/small>/);
assert.match(body,/&#60;prod&#62;.*HEAD &#60;sha&#62;.*2 matching.*href="#Service\/web".*Changed.*Rollback paused sync.*&#60;field&#62;.*Recorded &#60;old&#62;/);
assert.doesNotMatch(body,/button/);
showReport = (title, path, render) => [title, path, render];
action("git-drift").then(args => assert.deepEqual(args, ["Git drift", "git-drift", driftView]));
`)
}

func TestGitProposal(t *testing.T) {
	client := &api.Client{Addrs: []string{"https://one.example.com"}, HTTP: &http.Client{Transport: fake(func(r *http.Request) *http.Response {
		return answer(200, `[]`)
	})}}
	source := &GitSource{Set: "prod"}
	h := handler(client, origin, Sources{Git: source})
	if strings.Contains(get(h, "/state").Body.String(), `"gitPR"`) {
		t.Fatal("unexpected PR mode")
	}
	source.GitHub = &GitHubLinks{Repo: "org/project", Base: "main", Dir: "env/prod"}
	if body := get(h, "/state").Body.String(); !strings.Contains(body, `"gitPR":true`) || strings.Contains(body, "org/project") {
		t.Fatal("expected just the PR flag")
	}
	testViews(t, `
const assert = require("node:assert/strict");
const web = {kind:"Service",name:"web",labels:{gitset:"prod"},spec:{}};
state.gitset = "prod";
assert.match(detail(web), /data-action="edit".*data-action="delete"/);
state.gitPR = true;
assert.match(detail(web), /Deployment timeline.*propose PR/);
assert.doesNotMatch(detail(web), /data-action="(edit|delete)"/);
assert.match(detail({...web,labels:{gitset:"other"}}), /data-action="edit".*data-action="delete"/);
const report = {gitset:"prod",commit:"a".repeat(40),differences:[],matching:1};
assert.doesNotMatch(driftView(report), /github\.com|id="topic"/);
report.github = {repo:"org/project",base:"main",dir:"env/prod"};
const input = {}, output = {}, fields = {}, buttons = {replaceChildren(){},append(){}};
document.querySelector = s => ({"#fields":fields,"#topic":input,"#compare":output,"#buttons":buttons})[s] || {};
document.createElement = () => ({});
dialog.open = true;
let requests = 0;
api = async (...args) => { requests++; assert.deepEqual(args,["git-drift"]); return report; };
let done = false;
process.on("beforeExit", () => assert.ok(done));
action("git-drift").then(() => {
  assert.match(fields.innerHTML, /rel="noopener noreferrer" href="https:\/\/github\.com\/org\/project\/tree\/a{40}\/env\/prod"/);
  input.value = "work/scale-1.2";
  input.oninput();
  assert.match(output.innerHTML, /rel="noopener noreferrer" href="https:\/\/github\.com\/org\/project\/compare\/main\.\.\.work\/scale-1\.2\?expand=1"/);
  assert.match(output.innerHTML, /nothing pr -repo org\/project -base main -at a{40} -head work\/scale-1\.2/);
  for (const bad of ["", "main", "HEAD", "refs/heads/x", "..", "fork:x", "x#y", "//evil", "x?y", "a.lock", "<x>", "x...y", "a".repeat(257)]) {
    input.value = bad;
    input.oninput();
    assert.doesNotMatch(output.innerHTML, /<|href/);
  }
  assert.equal(requests,1);
  done = true;
}).catch(err => {console.error(err); process.exitCode = 1});
`)
}
