package server

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

func TestEventsAccess(t *testing.T) {
	ss, _ := cluster(t, 1)
	s, _ := leader(t, ss)
	results(t, call(t, s, "POST", "/v1/apply", tok, svc))
	for _, bearer := range []string{"", ScrapeToken(tok), RunToken(tok, "build"), workerPrefix + strings.Repeat("a", 64)} {
		if rec := call(t, s, "GET", "/v1/events", bearer, nil); rec.Code != 401 {
			t.Fatalf("got %d, want unauthorized", rec.Code)
		}
	}
	rec := call(t, s, "GET", "/v1/events", tok, nil)
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"object":"Service/s"`) || strings.Contains(rec.Body.String(), "sleep") {
		t.Fatal("expected sanitized service event", rec.Code)
	}
	observer, err := ObserverToken(tok, "on-call", time.Minute, "events")
	if err != nil {
		t.Fatal(err)
	}
	const endpoint = "https://example.com/v1/events"
	for _, query := range []string{"", "?object=Service%2Fs&since=0"} {
		rec := call(t, s, "GET", endpoint+query, observer, nil)
		if rec.Code != 200 || rec.Header().Get("Cache-Control") != "no-store" || !strings.Contains(rec.Body.String(), `"object":"Service/s"`) || strings.Contains(rec.Body.String(), "sleep") {
			t.Fatal("expected sanitized events for delegated read", rec.Code)
		}
	}
	if rec := call(t, s, "GET", endpoint+"?object=Service%2Fother", observer, nil); rec.Code != 200 || strings.TrimSpace(rec.Body.String()) != "[]" {
		t.Fatal("ignored event filter")
	}
	forged := httptest.NewRequest("GET", endpoint, nil)
	forged.Header.Set("X-Nothing-By", "observer on-call")
	denied := httptest.NewRecorder()
	s.handleEvents(denied, forged)
	if denied.Code != 401 {
		t.Fatal("trusted caller's identity header")
	}
	// Auth normally allows all requests when no token is configured.
	w := httptest.NewRecorder()
	new(Server).handleEvents(w, httptest.NewRequest("GET", "/v1/events", nil))
	if w.Code != 401 {
		t.Fatal("tokenless cluster exposed events")
	}
}

func TestEventsFilter(t *testing.T) {
	s := &Server{cfg: Config{Token: tok}, store: store.New()}
	at := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	obj := &spec.Object{Meta: spec.Meta{Kind: spec.KindService, Name: "web"}}
	s.store.Apply(1, store.Encode(&store.Batch{Time: at, Ops: []store.Op{store.Put(obj)}}))
	s.store.Apply(2, store.Encode(&store.Batch{Time: at.Add(time.Second), Ops: []store.Op{
		store.Delete(obj.Kind, obj.Name), store.Put(obj),
		store.Put(&spec.Object{Meta: spec.Meta{Kind: spec.KindJob, Name: "web"}}),
	}}))
	get := func(q string) *httptest.ResponseRecorder {
		r := httptest.NewRequest("GET", "/v1/events?"+q, nil)
		r.Header.Set("Authorization", "Bearer "+tok)
		w := httptest.NewRecorder()
		s.handleEvents(w, r)
		return w
	}
	for _, q := range []string{"object=svc/web&since=1", "object=Service%2Fweb&since=2026-03-01T12:00:01Z"} {
		w := get(q)
		var list []store.ClusterEvent
		if w.Code != 200 || w.Header().Get("X-Nothing-Index") != "2" || json.Unmarshal(w.Body.Bytes(), &list) != nil ||
			len(list) != 2 || list[0].Type != "deleted" || list[1].Type != "created" ||
			list[1].UID != 2 || list[1].Object != "Service/web" {
			t.Fatalf("%s: %d %s", q, w.Code, w.Body)
		}
	}
	s.store.Apply(3, store.Encode(&store.Batch{Time: time.Now().UTC(), Ops: []store.Op{store.Delete(obj.Kind, obj.Name)}}))
	if w := get("since=30m"); w.Code != 200 || !strings.Contains(w.Body.String(), `"index":3`) {
		t.Fatal(w.Code, w.Body)
	}
	if w := get("since=3"); w.Code != 200 || strings.TrimSpace(w.Body.String()) != "[]" {
		t.Fatal(w.Code, w.Body)
	}
	if w := get("since=4"); w.Code != 503 {
		t.Fatal("accepted a cursor ahead of the store")
	}
	for _, q := range []string{"since=-1s", "since=no", "since=2&since=1", "object=web", "object=Job/a/b", "object=Other/name"} {
		if w := get(q); w.Code != 400 {
			t.Fatalf("%s: %d", q, w.Code)
		}
	}
}
