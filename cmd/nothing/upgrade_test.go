package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/zoctl/nothing/internal/api"
)

func TestUpgradeStatus(t *testing.T) {
	calls := 0
	body := `[
 {"kind":"Node","name":"c","status":{"ready":true,"version":"v1"}},
 {"kind":"Node","name":"b","status":{"ready":true,"version":"v2","supervisorVersion":"v1","installedVersion":"v2","idleUpgrade":"reports"}},
 {"kind":"Node","name":"a","status":{"ready":true,"version":"v1","supervisorVersion":"v1","installedVersion":"v1"}}]`
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Method != "GET" || r.URL.RequestURI() != "/v1/objects/Node" {
			t.Fatalf("%s %s", r.Method, r.URL)
		}
		fmt.Fprint(w, body)
	})
	c := &api.Client{Addrs: []string{"http://cluster"}, HTTP: &http.Client{Transport: handlerTransport{h}}}
	var out bytes.Buffer
	run := func(args ...string) error { out.Reset(); return upgradeStatus(t.Context(), &out, c, args) }
	for _, args := range [][]string{nil, {"start"}, {"status", "node"}, {"status", "-o", "yaml"}} {
		if run(args...) == nil || calls != 0 {
			t.Fatal(args)
		}
	}
	if err := run("status"); err != nil {
		t.Fatal(err)
	}
	text := strings.Join(strings.Fields(out.String()), " ")
	if !strings.Contains(text, "a v1 v1 v1 - versions match b v2 v1 v2 reports waiting: status delivery c v1 - - - unknown process versions") {
		t.Fatal(text)
	}
	if err := run("status", "-o", "json"); err != nil {
		t.Fatal(err)
	}
	var rows []upgradeRow
	if json.Unmarshal(out.Bytes(), &rows) != nil || len(rows) != 3 || rows[1].Node != "b" || rows[1].Status != "waiting: status delivery" || rows[1].Supervisor != "v1" || rows[1].IdleUpgrade != "reports" || rows[2].Installed != "" {
		t.Fatal(out.String())
	}
	body = `[{"kind":"Service","name":"wrong"}]`
	if run("status") == nil || out.Len() != 0 {
		t.Fatal("invalid response accepted")
	}
}
