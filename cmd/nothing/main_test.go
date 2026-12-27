package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/spec"
)

// handlerTransport answers requests with a handler, no listener.
type handlerTransport struct{ h http.Handler }

func (t handlerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	w := httptest.NewRecorder()
	t.h.ServeHTTP(w, r)
	return w.Result(), nil
}

func TestSupervisorHandoffFlags(t *testing.T) {
	for _, args := range [][]string{
		{"-handoff", "web"}, {"-part", "control", "-handoff", "web"},
		{"-part", "supervisor", "-handoff="}, {"-part", "supervisor", "-handoff", "a/b"},
		{"-part", "supervisor", "-handoff", "web,web"}, {"-part", "supervisor", "-handoff", "web,"},
		{"-part", "supervisor", "-fallback"}, {"-part", "supervisor", "-handoff", "web", "-fallback-child"},
		{"-part", "supervisor", "-handoff", "web", "-fallback", "-inherit", "3:4"},
		{"-part", "supervisor", "-inherit", "3:4"}, {"-part", "supervisor", "-handoff", "web", "-inherit="},
		{"-part", "supervisor", "-handoff", "web", "-slots", "dir"}, {"-part", "supervisor", "-handoff", "web", "-trial", "dir"},
	} {
		err := dispatch(t.Context(), &bytes.Buffer{}, "agent", append([]string{"-config", "missing.yaml"}, args...))
		if err == nil || !strings.Contains(err.Error(), "-handoff SERVICE") {
			t.Errorf("%v: %v", args, err)
		}
	}
}

func TestSupervisorRescueFlags(t *testing.T) {
	for _, args := range [][]string{
		{"-rescue", "web"}, {"-part", "control", "-rescue", "web"},
		{"-part", "supervisor", "-rescue="}, {"-part", "supervisor", "-rescue-child"},
		{"-part", "supervisor", "-rescue", "web", "-slots", "dir"},
		{"-part", "supervisor", "-rescue", "web", "-handoff", "web"},
		{"-part", "supervisor", "-rescue", "web", "-inherit", "3:4"},
	} {
		if err := dispatch(t.Context(), &bytes.Buffer{}, "agent", args); err == nil || !strings.Contains(err.Error(), "-rescue SERVICE") {
			t.Errorf("%v: %v", args, err)
		}
	}
}

func TestSupervisorSlotFlags(t *testing.T) {
	for _, args := range [][]string{
		{"-slots", "dir"}, {"-part", "control", "-slots", "dir"},
		{"-slot-notify"}, {"-part", "supervisor", "-slot-notify"},
		{"-part", "supervisor", "-slot-notify", "-rescue", "web"},
		{"-part", "supervisor", "-slots="}, {"-part", "supervisor", "-trial="},
		{"-part", "supervisor", "-slots", "dir", "-trial", "dir"},
	} {
		err := dispatch(t.Context(), &bytes.Buffer{}, "agent", append([]string{"-config", "missing.yaml"}, args...))
		if err == nil || !strings.Contains(err.Error(), "-slots DIR") {
			t.Errorf("%v: %v", args, err)
		}
	}
}

func TestRollbackPins(t *testing.T) {
	var calls int
	var path string
	var code int
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Method != "POST" || r.URL.RequestURI() != path {
			t.Errorf("unexpected %s %s, want POST %s", r.Method, r.URL, path)
		}
		if code != 200 {
			http.Error(w, "restore unavailable", code)
			return
		}
		w.Write([]byte(`{"ref":"Service/web","generation":5}`))
	})
	c := &api.Client{Addrs: []string{"http://cluster"}, HTTP: &http.Client{Transport: handlerTransport{h}}}
	var out bytes.Buffer
	for _, args := range []string{
		"svc web -uid 7 -version 20", "svc web -uid 7 -to 2", "svc web -version 20 -to 2",
		"svc web -uid 0", "svc web -version=0 -to 2", "svc web -uid 7 -version 20 -to 0",
		"svc ../web -uid 7 -version 20 -to 2", "secret web -uid 7 -version 20 -to 2",
	} {
		if err := rollback(t.Context(), &out, c, strings.Fields(args)); err == nil || calls != 0 {
			t.Fatal("accepted", args)
		}
	}
	for _, tc := range []struct{ args, path string }{
		{"svc web", "/v1/objects/svc/web/rollback?generation=0"},
		{"svc web -to 2", "/v1/objects/svc/web/rollback?generation=2"},
		{"-uid 7 svc web -version 20 -to 2", "/v1/objects/Service/web/restore/7/20/2"},
	} {
		for _, code = range []int{200, 404, 409} {
			out.Reset()
			path, calls = tc.path, 0
			err := rollback(t.Context(), &out, c, strings.Fields(tc.args))
			want := ""
			if code == 200 {
				want = "Service/web rolled back, now generation 5\n"
			}
			if (err == nil) != (code == 200) || calls != 1 || out.String() != want {
				t.Fatalf("%s: %d: %d calls, output %q, err %v", tc.args, code, calls, out.String(), err)
			}
		}
	}
}

func TestCanaryPromote(t *testing.T) {
	var calls int
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Method != "POST" || r.URL.Path != "/v1/routes/split/promote/41/25" {
			t.Errorf("unexpected %s %s", r.Method, r.URL)
		}
		if calls > 1 {
			http.Error(w, "conflict", 409)
		}
	})
	c := &api.Client{Addrs: []string{"http://cluster"}, HTTP: &http.Client{Transport: handlerTransport{h}}}
	var out bytes.Buffer
	for _, args := range [][]string{{"split"}, {"split", "-version", "41"}, {"split", "-weight", "25"}, {"split", "-version", "41", "-weight", "101"}, {"../split", "-weight", "25", "-version", "41"}} {
		if promote(t.Context(), &out, c, args) == nil {
			t.Fatal("accepted", args)
		}
	}
	args := []string{"split", "-version", "41", "-weight", "25"}
	if err := promote(t.Context(), &out, c, args); err != nil || out.String() != "Route/split promoted to 25%\n" {
		t.Fatal(err, out.String())
	}
	out.Reset()
	if err := promote(t.Context(), &out, c, args); err == nil || out.Len() != 0 || calls != 2 {
		t.Fatal(err, calls, out.String())
	}
}
func TestSecretSetKeepsTheOthers(t *testing.T) {
	stored := map[string]*spec.Object{
		"app": {Meta: spec.Meta{Kind: spec.KindSecret, Name: "app", Labels: map[string]string{"team": "web"}, UID: 7},
			Spec: json.RawMessage(`{"data":{"a":"1","b":"2"}}`)},
	}
	var applied [][]*spec.Object
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v1/objects/Secret/"):
			if r.URL.Query().Get("reveal") != "1" {
				t.Errorf("read without reveal: %s", r.URL)
			}
			o := stored[strings.TrimPrefix(r.URL.Path, "/v1/objects/Secret/")]
			if o == nil {
				http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
				return
			}
			json.NewEncoder(w).Encode(o)
		case r.Method == http.MethodPost && r.URL.Path == "/v1/apply":
			var objs []*spec.Object
			json.NewDecoder(r.Body).Decode(&objs)
			applied = append(applied, objs)
			w.Write([]byte("[]"))
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL)
		}
	})
	c := &api.Client{Addrs: []string{"http://cluster"}, HTTP: &http.Client{Transport: handlerTransport{h}}}
	ctx := context.Background()
	var out bytes.Buffer
	if err := secretSet(ctx, &out, c, "app", "b", "s3cret\n"); err != nil {
		t.Fatal(err)
	}
	if err := secretSet(ctx, &out, c, "new", "k", "v"); err != nil {
		t.Fatal(err)
	}
	if err := secretSet(ctx, &out, c, "app", "a", "1"); err != nil {
		t.Fatal(err)
	}
	if err := secretSet(ctx, &out, c, "app", "a", ""); err == nil {
		t.Error("an empty value was set")
	}
	if len(applied) != 2 {
		t.Fatalf("applied %d times, want 2 (the unchanged one skipped)", len(applied))
	}
	var s spec.SecretSpec
	o := applied[0][0]
	json.Unmarshal(o.Spec, &s)
	if o.Kind != spec.KindSecret || o.Name != "app" || o.Labels["team"] != "web" || o.UID != 0 ||
		s.Data["a"] != "1" || s.Data["b"] != "s3cret\n" || len(s.Data) != 2 {
		t.Errorf("applied %+v %v", o.Meta, s.Data)
	}
	json.Unmarshal(applied[1][0].Spec, &s)
	if applied[1][0].Name != "new" || s.Data["k"] != "v" {
		t.Errorf("new secret %+v %v", applied[1][0].Meta, s.Data)
	}
	if strings.Contains(out.String(), "s3cret") {
		t.Errorf("printed a value: %s", out.String())
	}
}

func TestGetEveryKind(t *testing.T) {
	objs := map[string][]*spec.Object{
		spec.KindConfig: {{Meta: spec.Meta{Kind: spec.KindConfig, Name: "app"}, Spec: json.RawMessage(`{"data":{"a":"1"}}`)}},
		spec.KindNode: {{Meta: spec.Meta{Kind: spec.KindNode, Name: "n1"},
			Status: json.RawMessage(`{"ready":true,"ip":"10.0.0.1","os":"linux","arch":"arm64","runtimes":["exec"]}`)}},
	}
	var paths []string
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		kind := strings.TrimPrefix(r.URL.Path, "/v1/objects/")
		list := objs[kind]
		if list == nil {
			list = []*spec.Object{}
		}
		json.NewEncoder(w).Encode(list)
	})
	c := &api.Client{Addrs: []string{"http://cluster"}, HTTP: &http.Client{Transport: handlerTransport{h}}}
	var out bytes.Buffer
	if err := get(context.Background(), &out, c, nil); err != nil {
		t.Fatal(err)
	}
	if len(paths) != len(spec.Kinds) {
		t.Errorf("asked for %v, want every kind", paths)
	}
	got := out.String()
	for _, want := range []string{"CONFIG ", "app ", "NODE ", "n1 ", "10.0.0.1"} {
		if !strings.Contains(got, want) {
			t.Errorf("no %q in\n%s", want, got)
		}
	}
	if strings.Contains(got, "SERVICE") || strings.Count(got, "\n\n") != 1 {
		t.Errorf("empty kinds or spacing wrong:\n%s", got)
	}
	out.Reset()
	if err := get(context.Background(), &out, c, []string{"-o", "json"}); err != nil {
		t.Fatal(err)
	}
	var all []spec.Object
	if err := json.Unmarshal(out.Bytes(), &all); err != nil || len(all) != 2 {
		t.Errorf("json %d objects, %v:\n%s", len(all), err, out.String())
	}
	if err := get(context.Background(), &out, c, []string{"-w"}); err == nil {
		t.Error("get -w with no kind worked")
	}
}

// Two people setting keys of one secret at once both keep theirs: the
// second finds the secret changed under it and goes again.
func TestSecretSetRaced(t *testing.T) {
	cur := &spec.Object{Meta: spec.Meta{Kind: spec.KindSecret, Name: "app", Generation: 4}, Spec: json.RawMessage(`{"data":{"a":"1"}}`)}
	raced := false
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet:
			json.NewEncoder(w).Encode(cur)
		case r.URL.Query().Get("generation") != strconv.FormatUint(cur.Generation, 10):
			t.Errorf("applied over generation %q, the secret is at %d", r.URL.Query().Get("generation"), cur.Generation)
		case !raced:
			// Somebody else's key got in between the read and the write.
			raced = true
			cur = &spec.Object{Meta: spec.Meta{Kind: spec.KindSecret, Name: "app", Generation: 5}, Spec: json.RawMessage(`{"data":{"a":"1","theirs":"x"}}`)}
			w.WriteHeader(http.StatusConflict)
			w.Write([]byte(`{"error":"conflict: Secret/app is at generation 5, not 4"}`))
		default:
			var objs []*spec.Object
			json.NewDecoder(r.Body).Decode(&objs)
			cur = &spec.Object{Meta: spec.Meta{Kind: spec.KindSecret, Name: "app", Generation: 6}, Spec: objs[0].Spec}
			w.Write([]byte("[]"))
		}
	})
	c := &api.Client{Addrs: []string{"http://cluster"}, HTTP: &http.Client{Transport: handlerTransport{h}}}
	var out bytes.Buffer
	if err := secretSet(context.Background(), &out, c, "app", "mine", "y"); err != nil {
		t.Fatal(err)
	}
	var s spec.SecretSpec
	json.Unmarshal(cur.Spec, &s)
	if len(s.Data) != 3 || s.Data["theirs"] != "x" || s.Data["mine"] != "y" {
		t.Fatalf("after both: %v", s.Data)
	}
}
