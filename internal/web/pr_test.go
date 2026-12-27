package web

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/spec"
)

func TestGitPR(t *testing.T) {
	base, head := strings.Repeat("a", 40), strings.Repeat("b", 40)
	objects, err := spec.ParseYAML([]byte("kind: Config\nname: settings\nlabels: {gitset: prod}\nspec: {data: {key: desired}}\n"))
	if err != nil {
		t.Fatal(err)
	}
	source := &GitSource{Set: "prod", GitHub: &GitHubLinks{Repo: "org/deploy", Base: "main"}, Read: func(context.Context) (string, []*spec.Object, error) { return base, objects, nil }}
	client := &api.Client{Addrs: []string{"https://one.example.com"}, HTTP: &http.Client{Transport: fake(func(r *http.Request) *http.Response {
		if r.Method != "GET" {
			t.Fatal("cluster write")
		}
		if r.URL.Path == "/v1/status" {
			return answer(200, `{"caught_up":true}`)
		}
		return answer(200, `[]`)
	})}}
	h := handler(client, origin, Sources{Git: source})
	post := func(step, body, from string, code int) string {
		t.Helper()
		r := httptest.NewRequest("POST", "/git-pr/"+step, strings.NewReader(body))
		r.Header.Set("Origin", from)
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != code || strings.Contains(w.Body.String(), "private") {
			t.Fatalf("%s: got %d, want %d or leaked information", step, w.Code, code)
		}
		return w.Body.String()
	}
	body := `{"topic":"work/x","commit":"` + base + `"}`
	post("preview", body, origin, 404)
	calls, writes := 0, 0
	source.Draft = func(ctx context.Context, commit, topic, approval string) (DraftResult, error) {
		calls++
		if commit != base || topic != "work/x" {
			t.Fatal("wrong target")
		}
		if approval == "" {
			return DraftResult{HeadSHA: head, Approval: "private approval"}, nil
		}
		if approval != "private approval" {
			t.Fatal("wrong approval")
		}
		writes++
		if writes == 1 {
			return DraftResult{}, errors.New("private failure")
		}
		return DraftResult{Number: 42}, nil
	}
	h = handler(client, origin, Sources{Git: source})
	post("preview", body, origin, 409)
	drift := func() {
		t.Helper()
		w := get(h, "/git-drift")
		if !strings.Contains(w.Body.String(), `"canSubmit":true`) {
			t.Fatalf("no submission: %s", w.Body.String())
		}
	}
	drift()
	post("preview", body, "https://other.example.com", 403)
	post("preview", body+body, origin, 400)
	post("preview", strings.Replace(body, "work/x", "main", 1), origin, 400)
	post("preview", strings.Replace(body, `{`, `{"repo":"other/repo",`, 1), origin, 400)
	post("submit", body, origin, 400)
	if calls != 0 {
		t.Fatal("called broker before preview")
	}
	preview := func() string {
		t.Helper()
		var p struct{ HeadSHA, Ticket string }
		if json.Unmarshal([]byte(post("preview", body, origin, 200)), &p) != nil || p.HeadSHA != head || p.Ticket == "" {
			t.Fatal("invalid preview")
		}
		return strings.TrimSuffix(body, "}") + `,"ticket":"` + p.Ticket + `"}`
	}
	old := preview()
	req := preview()
	post("submit", old, origin, 409)
	post("submit", strings.Replace(req, "work/x", "work/y", 1), origin, 409)
	post("submit", strings.Replace(req, base, head, 1), origin, 409)
	post("submit", req, origin, 502)
	post("submit", req, origin, 409)
	req = preview()
	if strings.TrimSpace(post("submit", req, origin, 200)) != `{"number":42}` {
		t.Fatal("no confirmation")
	}
	post("submit", req, origin, 409)
	req = preview()
	base = strings.Repeat("c", 40)
	drift()
	post("submit", req, origin, 409)
	if writes != 2 || calls != 6 {
		t.Fatalf("%d writes in %d calls", writes, calls)
	}
}

func TestGitPRExpired(t *testing.T) {
	review := prReview{commit: "old", topic: "fix", ticket: "stale", expires: time.Now().Add(-time.Second)}
	r := httptest.NewRequest("POST", "/git-pr/submit", strings.NewReader(`{"commit":"old","topic":"fix","ticket":"stale"}`))
	r.SetPathValue("step", "submit")
	w := httptest.NewRecorder()
	review.handle(w, r, &GitSource{GitHub: &GitHubLinks{Base: "main"}})
	if w.Code != 409 {
		t.Fatal("accepted expired ticket")
	}
}

func TestGitPRView(t *testing.T) {
	testViews(t, `
const assert = require("node:assert/strict");
const commit = "a".repeat(40), headSHA = "b".repeat(40), topic = "work/x";
const report = {gitset:"prod",commit,differences:[],matching:1,canSubmit:true,github:{repo:"org/deploy",base:"main",dir:"env"}};
const fields = {}, input = {}, output = {querySelector(){return this.innerHTML.includes("href")}}, actions = new Map();
const controls = {replaceChildren(){actions.clear()},append(b){actions.set(b.textContent,b)}};
document.querySelector = s => ({"#fields":fields,"#topic":input,"#compare":output,"#buttons":controls})[s] || {};
document.createElement = () => ({});
dialog.open = true;
const calls = [];
api = async (path, body) => {
  if (path === "git-drift") return report;
  calls.push([path,body]);
  return path === "git-pr/preview" ? {headSHA,ticket:"one"} : {number:42};
};
let done = false;
process.on("beforeExit", () => assert.ok(done));
action("git-drift").then(async () => {
  const preview = actions.get("Preview draft PR");
  assert.ok(preview.disabled);
  input.value = topic;
  input.oninput();
  await preview.onclick();
  assert.deepEqual(calls,[["git-pr/preview",{commit,topic}]]);
  assert.match(fields.innerHTML,/Review work\/x.*org\/deploy.*main.*compare\/a{40}\.\.\.b{40}/);
  assert.doesNotMatch(fields.innerHTML,/one/);
  await actions.get("Create draft PR").onclick();
  assert.deepEqual(calls[1],["git-pr/submit",{commit,topic,ticket:"one"}]);
  assert.match(fields.innerHTML,/github\.com\/org\/deploy\/pull\/42/);
  assert.equal(actions.size,0);
  done = true;
}).catch(err => {console.error(err);process.exitCode = 1});
`)
}
