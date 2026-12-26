package server

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/diagnostic"
	"github.com/zoctl/nothing/internal/spec"
)

func TestRotationCounts(t *testing.T) {
	pin := api.SecretRevision{Name: "db", Version: 6}
	consumers := []diagnostic.Consumer{{Node: "a", Task: "main", Launch: 6}, {Node: "a", Task: "helper", Launch: 4}, {Node: "a", Task: "pending"}, {Node: "a", Task: "future", Launch: 7}, {Node: "stale", Task: "main", Launch: 6}, {Node: "a"}}
	got := rotationCounts(pin, consumers, map[string]bool{"a": true})
	if got.Current != 1 || got.Earlier != 1 || got.Unknown != 3 || got.Files != 1 {
		t.Fatal(got)
	}
}

func TestRotationObserver(t *testing.T) {
	for _, reads := range [][]string{{"rotation/db/0"}, {"rotation/db/01"}, {"rotation/db"}, {"rotation/../1"}, {"rotation/db/1/"}, {"rotation/db/1", "rotation/db/2"}, {"canary/web/2/1", "rotation/db/1"}} {
		if _, err := ObserverToken(tok, "ops", time.Minute, reads...); err == nil {
			t.Fatal("granted invalid reads", reads)
		}
	}
	ss, _ := testServers(t, 3, "https", Config{})
	l, f := leader(t, ss)
	const base = "https://example.com/v1/"
	const secret = "kind: Secret\nname: db\nspec: {data: {private: initial}}\n"
	results(t, call(t, l, "POST", base+"apply", tok, secret))
	pin := api.SecretRevision{Name: "db", Version: l.store.Get(spec.KindSecret, "db").Version}
	read := pin.Read()
	grant, err := ObserverToken(tok, "ops", time.Minute, read)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []*Server{l, f} {
		w := call(t, s, "GET", base+read, grant, nil)
		var got api.RotationResult
		dec := json.NewDecoder(w.Body)
		dec.DisallowUnknownFields()
		if w.Code != 200 || w.Header().Get("Cache-Control") != "no-store" || dec.Decode(&got) != nil || got != (api.RotationResult{SecretRevision: pin}) {
			t.Fatal("unexpected observer response", w.Code)
		}
	}
	for _, path := range []string{read + "?reveal=1", read + "?", read + "0", strings.Replace(read, "db", "other", 1), strings.Replace(read, "db", "%64b", 1), "objects/Secret/db", "objects/Secret/db?reveal=1", "objects/Instance", "events"} {
		if w := call(t, f, "GET", base+path, grant, nil); w.Code != 401 {
			t.Fatal("scope escaped", path, w.Code)
		}
	}
	if w := call(t, l, "GET", base+read, grant, "body"); w.Code != 401 {
		t.Fatal("accepted body")
	}
	if w := call(t, l, "GET", "/v1/"+read, grant, nil); w.Code != 401 {
		t.Fatal("accepted cleartext")
	}
	results(t, call(t, l, "POST", base+"apply", tok, strings.Replace(secret, "initial", "changed", 1)))
	if w := call(t, f, "GET", base+read, grant, nil); w.Code != 409 {
		t.Fatal("grant followed new Secret", w.Code)
	}
}
