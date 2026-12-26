package main

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/server"
	"github.com/zoctl/nothing/internal/spec"
)

const hookTestSHA = "a123456789abcdef0123456789abcdef01234567"

func hookBody(at time.Time) string {
	return fmt.Sprintf(`{"repository":{"full_name":"org/project","pushed_at":%d},"ref":"refs/heads/main","after":"%s","deleted":false,"workflow":"other","inputs":{"extra":"ignored"}}`, at.Unix(), hookTestSHA)
}

func testHook(t *testing.T, upstream http.HandlerFunc) *pushHook {
	t.Helper()
	t.Setenv("NOTHING_TOKEN", "")
	t.Setenv("NOTHING_PREVIEW_TOKEN", "")
	t.Setenv("NOTHING_RUN_TOKEN", server.RunToken("test", "build"))
	t.Setenv("NOTHING_ADDR", "https://cluster.example.com:4650")
	t.Setenv("NOTHING_CACERT", "")
	t.Setenv("NOTHING_HOOK_SECRET", strings.Repeat("x", 32))
	c, err := hookClient()
	if err != nil {
		t.Fatal(err)
	}
	c.HTTP.Transport = handlerTransport{upstream}
	return &pushHook{repo: "org/project", branch: "main", workflow: "build", state: t.TempDir(), secret: []byte(os.Getenv("NOTHING_HOOK_SECRET")), client: c}
}

func hookRequest(body string) *http.Request {
	r := httptest.NewRequest("POST", "/github", strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json; charset=utf-8")
	r.Header.Set("X-GitHub-Event", "push")
	r.Header.Set("X-GitHub-Delivery", "first")
	mac := hmac.New(sha256.New, []byte(os.Getenv("NOTHING_HOOK_SECRET")))
	io.WriteString(mac, body)
	r.Header.Set("X-Hub-Signature-256", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	return r
}

func hookStatus(h *pushHook, r *http.Request) int {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Body.Len() != 0 {
		return -1
	}
	return w.Code
}

func TestHookPush(t *testing.T) {
	var calls atomic.Int32
	h := testHook(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Method != "POST" || r.URL.String() != "https://cluster.example.com:4650/v1/workflows/build/run" ||
			r.Header.Get("Authorization") != "Bearer "+server.RunToken("test", "build") || r.Header.Get("X-Hub-Signature-256") != "" {
			t.Error("wrong target or credentials")
		}
		if d, ok := r.Context().Deadline(); !ok || time.Until(d) > 4*time.Second {
			t.Error("missing run deadline")
		}
		if b, err := io.ReadAll(r.Body); err != nil || string(b) != `{"inputs":{"ref":"`+hookTestSHA+`"}}` {
			t.Error("expected only the commit as ref")
		}
		io.WriteString(w, `{"run":"build-1"}`)
	})
	body := hookBody(time.Now())
	// Race a redelivery with a changed, unsigned delivery header.
	codes := make(chan int, 2)
	for _, id := range []string{"first", "second"} {
		r := hookRequest(body)
		r.Header.Set("X-GitHub-Delivery", id)
		go func() { codes <- hookStatus(h, r) }()
	}
	a, b := <-codes, <-codes
	if !((a == 202 && b == 409) || (a == 409 && b == 202)) || calls.Load() != 1 {
		t.Fatalf("statuses %d, %d; runs %d", a, b, calls.Load())
	}
}

func TestHookMint(t *testing.T) {
	t.Setenv("NOTHING_CONFIG", t.TempDir()+"/missing")
	t.Setenv("NOTHING_CACERT", "")
	t.Setenv("NOTHING_TOKEN", "test-key")
	var out strings.Builder
	for _, args := range []string{"mint", "mint workflow/build/1 ci", "mint workflow/build/0/1 ci", "mint workflow/build/1/03 ci", "mint -ttl 25h workflow/build/1/3 ci", "mint workflow/build/1/3 ../ci"} {
		if dispatch(t.Context(), &out, "hook", strings.Fields(args)) == nil || out.Len() != 0 {
			t.Fatal("accepted", args)
		}
	}
	if err := dispatch(t.Context(), &out, "hook", strings.Fields("mint -ttl 24h workflow/build/1/3 ci")); err != nil {
		t.Fatal(err)
	}
	grant := strings.TrimSpace(out.String())
	calls := 0
	h := testHook(t, func(w http.ResponseWriter, r *http.Request) {
		calls++
		b, err := io.ReadAll(r.Body)
		if err != nil || string(b) != `"`+hookTestSHA+`"` || r.Method != "POST" || r.URL.RequestURI() != "/v1/workflows/build/push" || r.Header.Get("Authorization") != "Bearer "+grant {
			t.Error("unexpected push request")
		}
		io.WriteString(w, `{"run":"build-1"}`)
	})
	t.Setenv("NOTHING_RUN_TOKEN", grant)
	c, err := hookClient()
	if err != nil {
		t.Fatal(err)
	}
	c.HTTP = h.client.HTTP
	h.client = c
	if got := hookStatus(h, hookRequest(hookBody(time.Now()))); got != 202 {
		t.Fatal(got)
	}
	update := strings.Repeat("0", 40) + " " + hookTestSHA + " refs/heads/main\n"
	for _, name := range []string{"build", "other"} {
		err := postReceive(t.Context(), strings.NewReader(update), io.Discard, []string{"-workflow", name, "-branch", "main"}, func() (*api.Client, error) { return c, nil })
		if (err == nil) != (name == "build") {
			t.Fatal("unexpected grant scope", name, err)
		}
	}
	if calls != 2 {
		t.Fatal("unexpected calls", calls)
	}
}

func TestHookReject(t *testing.T) {
	h := testHook(t, func(http.ResponseWriter, *http.Request) { t.Error("unexpected run") })
	now := time.Now()
	body := hookBody(now)
	for _, tc := range []struct {
		name, body string
		code       int
	}{
		{"bad JSON", body + "{}", 400},
		{"repository", strings.Replace(body, "org/project", "Org/project", 1), 403},
		{"branch", strings.Replace(body, "main", "main/other", 1), 403},
		{"tag", strings.Replace(body, "heads", "tags", 1), 403},
		{"deleted", strings.Replace(body, "false", "true", 1), 400},
		{"missing deletion flag", strings.Replace(body, `"deleted":false,`, "", 1), 400},
		{"null SHA", strings.Replace(body, hookTestSHA, strings.Repeat("0", 40), 1), 400},
		{"short SHA", strings.Replace(body, hookTestSHA, "abcdef", 1), 400},
		{"invalid SHA", strings.Replace(body, hookTestSHA, ";"+hookTestSHA[1:], 1), 400},
		{"stale", hookBody(now.Add(-6 * time.Minute)), 403},
		{"future", hookBody(now.Add(2 * time.Minute)), 403},
		{"oversize", body + strings.Repeat(" ", 1<<20), 413},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := hookRequest(tc.body)
			r.ContentLength = -1
			if got := hookStatus(h, r); got != tc.code {
				t.Errorf("status %d, want %d", got, tc.code)
			}
		})
	}
	for _, tc := range []struct {
		name   string
		change func(*http.Request)
		code   int
	}{
		{"method", func(r *http.Request) { r.Method = "GET" }, 404},
		{"query", func(r *http.Request) { r.RequestURI += "?input.ref=other" }, 404},
		{"event", func(r *http.Request) { r.Header.Set("X-GitHub-Event", "ping") }, 400},
		{"media", func(r *http.Request) { r.Header.Set("Content-Type", "text/plain") }, 400},
		{"no signature", func(r *http.Request) { r.Header.Del("X-Hub-Signature-256") }, 401},
		{"two signatures", func(r *http.Request) { r.Header.Add("X-Hub-Signature-256", "bad") }, 401},
		{"tampering", func(r *http.Request) { r.Body = io.NopCloser(strings.NewReader(body + " ")) }, 401},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := hookRequest(body)
			tc.change(r)
			if got := hookStatus(h, r); got != tc.code {
				t.Errorf("status %d, want %d", got, tc.code)
			}
		})
	}
}

func TestHookWrongRun(t *testing.T) {
	for _, reply := range []string{"", `{}`, `{"run":"other-1"}`, `{"run":"build-0"}`, `{"run":"build-1-2"}`} {
		h := testHook(t, func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, reply) })
		if got := hookStatus(h, hookRequest(hookBody(time.Now()))); got != 502 {
			t.Errorf("reply %q: status %d, want empty 502", reply, got)
		}
	}
}

func TestHookUpstreamFailure(t *testing.T) {
	calls := 0
	h := testHook(t, func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.Header().Set("Location", "/other")
		w.WriteHeader(http.StatusTemporaryRedirect)
		io.WriteString(w, r.Header.Get("Authorization"))
	})
	body := hookBody(time.Now())
	if got := hookStatus(h, hookRequest(body)); got != 502 {
		t.Fatalf("status %d, want empty 502", got)
	}
	restarted := testHook(t, func(http.ResponseWriter, *http.Request) { t.Error("replayed run") })
	restarted.state = h.state
	if got := hookStatus(restarted, hookRequest(body)); got != 409 || calls != 1 {
		t.Errorf("status %d, calls %d; must not redirect or retry", got, calls)
	}
	restarted.state = filepath.Join(h.state, "missing")
	if got := hookStatus(restarted, hookRequest(body)); got != 503 {
		t.Errorf("status %d without replay storage, want 503", got)
	}
}

func TestHookConfig(t *testing.T) {
	h := testHook(t, nil)
	for _, tc := range []struct{ key, value string }{
		{"NOTHING_TOKEN", strings.Repeat("a", 64)},
		{"NOTHING_RUN_TOKEN", ""},
		{"NOTHING_PREVIEW_TOKEN", "other"},
		{"NOTHING_ADDR", "http://cluster.example.com"},
		{"NOTHING_ADDR", "https://cluster.example.com,https://other.example.com"},
	} {
		t.Run(tc.key, func(t *testing.T) {
			t.Setenv(tc.key, tc.value)
			if _, err := hookClient(); err == nil {
				t.Error("unsafe client settings accepted")
			}
		})
	}
	if err := os.Chmod(h.state, 0777); err != nil {
		t.Fatal(err)
	}
	args := []string{"-repo", h.repo, "-branch", h.branch, "-workflow", h.workflow, "-socket", filepath.Join(h.state, "hook.sock"), "-state", h.state}
	if err := dispatch(t.Context(), io.Discard, "hook", args); err == nil || !strings.Contains(err.Error(), "socket directory") {
		t.Fatal("unprotected directories not rejected")
	}
}

func hookPreviewFixture(t *testing.T) (string, server.PreviewRequest, string) {
	t.Helper()
	p := server.PreviewRequest{App: "web", Domain: "preview.example.com", PR: 42, TTL: spec.Duration(2 * time.Hour),
		Image: "registry.example.com/org/web@sha256:" + strings.Repeat("abc1", 16)}
	plan, err := p.Plan()
	if err != nil {
		t.Fatal(err)
	}
	p.Approval = plan.Approval
	args := "-socket /hook/socket -state /state -repo org/project -base main -head " + hookTestSHA +
		" -app web -pr 42 -domain preview.example.com -ttl 2h -image " + p.Image + " -approve " + p.Approval
	t.Setenv("NOTHING_HOOK_SECRET", strings.Repeat("s", 32))
	t.Setenv("NOTHING_TOKEN", "")
	t.Setenv("NOTHING_RUN_TOKEN", "")
	grant, err := server.PushToken("fixture", "hook", "preview/web/"+p.Approval, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("NOTHING_PREVIEW_TOKEN", grant)
	t.Setenv("NOTHING_ADDR", "https://cluster.example.com")
	t.Setenv("NOTHING_CACERT", "")
	return args, p, plan.Service.Name
}

func TestHookPreviewConfig(t *testing.T) {
	args, p, _ := hookPreviewFixture(t)
	for _, change := range [][2]string{
		{"-approve " + p.Approval, ""}, {p.Approval, strings.Repeat("0", 64)}, {"2h", "1h"}, {"-ttl 2h", ""},
		{p.Image, "registry.example.com/org/web:latest"}, {p.Image, p.Image[:len(p.Image)-1] + "2"},
		{"-pr 42", "-pr 43"}, {"main", "*"}, {hookTestSHA, strings.Repeat("0", 40)}, {"-repo org/project", ""},
		{"-base main", "-base main -base main"}, {"-app web", "-app web -workflow build"},
	} {
		var h pushHook
		if _, err := h.parsePreview(strings.Fields(strings.Replace(args, change[0], change[1], 1))); err == nil {
			t.Error("accepted", change)
		}
	}
	for _, tc := range [][2]string{
		{"NOTHING_PREVIEW_TOKEN", ""}, {"NOTHING_PREVIEW_TOKEN", "cluster"}, {"NOTHING_PREVIEW_TOKEN", os.Getenv("NOTHING_HOOK_SECRET")},
		{"NOTHING_TOKEN", "cluster"}, {"NOTHING_RUN_TOKEN", "run"}, {"NOTHING_ADDR", "http://cluster.example.com"},
	} {
		t.Run(tc[0], func(t *testing.T) {
			t.Setenv(tc[0], tc[1])
			if _, err := hookPreviewClient(); err == nil {
				t.Error("accepted unsafe preview credentials or address")
			}
		})
	}
}

func TestHookPreview(t *testing.T) {
	args, p, name := hookPreviewFixture(t)
	var h pushHook
	if socket, err := h.parsePreview(strings.Fields(args)); err != nil || socket != "/hook/socket" {
		t.Fatal(socket, err)
	}
	h.state, h.secret = t.TempDir(), []byte(os.Getenv("NOTHING_HOOK_SECRET"))
	c, err := hookPreviewClient()
	if err != nil {
		t.Fatal(err)
	}
	h.client = c
	calls := 0
	want, _ := json.Marshal(p)
	reply := server.PreviewCreated{Name: name, Approval: p.Approval, UID: 1, Until: time.Now().UTC().Add(p.TTL.D())}
	c.HTTP.Transport = handlerTransport{http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		data, err := io.ReadAll(r.Body)
		if err != nil || string(data) != string(want) || r.Method != "POST" || r.URL.String() != "https://cluster.example.com"+server.PreviewPath ||
			r.Header.Get("Authorization") != "Bearer "+os.Getenv("NOTHING_PREVIEW_TOKEN") || r.Header.Get("X-Hub-Signature-256") != "" {
			t.Error("expected only the local preview request and credentials")
		}
		if d, ok := r.Context().Deadline(); !ok || time.Until(d) > 4*time.Second {
			t.Error("missing preview deadline")
		}
		json.NewEncoder(w).Encode(reply)
	})}
	request := func(body string) *http.Request {
		r := hookRequest(body)
		r.Header.Set("X-GitHub-Event", "pull_request")
		return r
	}
	now := time.Now().UTC()
	stamp := now.Format(time.RFC3339)
	const repo = `{"full_name":"org/project","fork":false,"id":7}`
	body := fmt.Sprintf(`{"action":"opened","number":42,"repository":%s,"pull_request":{
		"state":"open","number":42,"updated_at":%q,"closed_at":null,"merged_at":null,"draft":false,"merged":false,
		"head":{"sha":%q,"repo":%s},"base":{"ref":"main","repo":%s}},
		"image":"other:latest","ttl":"24h","approval":"other","inputs":{"secret":"ignored"}}`, repo, stamp, hookTestSHA, repo, repo)
	for _, change := range [][2]string{
		{"opened", "closed"}, {"opened", "edited"}, {"opened", "synchronize"}, {`"open"`, `"closed"`},
		{`"opened"`, `"synchronize","after":"` + strings.Repeat("b", 40) + `"`},
		{`"draft":false`, `"draft":true`}, {`"merged":false`, `"merged":true`}, {`"closed_at":null`, `"closed_at":"` + stamp + `"`},
		{stamp, now.Add(-6 * time.Minute).Format(time.RFC3339)}, {stamp, now.Add(2 * time.Minute).Format(time.RFC3339)},
		{"main", "other"}, {hookTestSHA, strings.Repeat("b", 40)}, {"42", "43"}, {"org/project", "other/project"},
		{`"repo":` + repo, `"repo":null`}, {`"repo":` + repo, `"repo":` + strings.Replace(repo, "false", "true", 1)},
		{`"repo":` + repo, `"repo":` + strings.Replace(repo, "org/", "fork/", 1)}, {`"id":7`, `"id":8`},
		{`"sha":`, `"sha":"wrong","sha":`}, {`"state":`, `"State":"closed","state":`}, {`"opened"`, `"opened","after":"wrong"`},
	} {
		bad := strings.Replace(body, change[0], change[1], 1)
		if got := hookStatus(&h, request(bad)); got != 400 && got != 403 {
			t.Errorf("change %v: status %d", change, got)
		}
	}
	for _, header := range []string{"X-GitHub-Event", "Content-Type", "X-Hub-Signature-256"} {
		r := request(body)
		r.Header.Add(header, r.Header.Get(header))
		if got := hookStatus(&h, r); got != 400 && got != 401 {
			t.Fatalf("repeated %s: status %d", header, got)
		}
	}
	unsigned := request(body)
	unsigned.Header.Del("X-Hub-Signature-256")
	if hookStatus(&h, unsigned) != 401 || hookStatus(&h, hookRequest(body)) != 400 || hookStatus(&h, request(body+"{}")) != 400 || calls != 0 {
		t.Fatal("failed to reject invalid delivery")
	}
	if got := hookStatus(&h, request(body)); got != 202 || calls != 1 {
		t.Fatal("create", got, calls)
	}
	replay := request(body)
	replay.Header.Set("X-GitHub-Delivery", "second")
	if hookStatus(&h, replay) != 409 || calls != 1 {
		t.Fatal("replayed creation")
	}
	reply.Approval = "wrong"
	sync := strings.Replace(body, `"opened"`, `"synchronize","after":"`+hookTestSHA+`"`, 1)
	if hookStatus(&h, request(sync)) != 502 || hookStatus(&h, request(sync)) != 409 || calls != 2 {
		t.Fatal("accepted a wrong receipt or retried")
	}
}
