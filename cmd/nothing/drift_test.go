package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/server"
)

func TestDrift(t *testing.T) {
	repo, git, write := manifestCheckout(t)
	write("prod/app.yaml", "kind: Service\nname: web\nlabels: {gitset: prod}\nspec: {run: {exec: private-value}}\n")
	git("add", ".")
	git("commit", "-qm", "app")
	head := git("rev-parse", "HEAD")
	for _, test := range []struct {
		scenario, approve, output string
		ok                        bool
		writes                    int
	}{
		{"changed", "", "changed Service/web", false, 0},
		{"unchanged", "", "in sync", true, 0},
		{"created", head, "missing Service/web", true, 1},
		{"changed", head, "applied 1", true, 1},
		{"orphan", head, "orphan Service/old", false, 0},
		{"other set", head, "", false, 0},
		{"old approval", "deadbeef", "", false, 0},
	} {
		t.Run(test.scenario, func(t *testing.T) {
			writes := 0
			h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if test.scenario == "old approval" {
					t.Fatal("cluster contacted before approval check")
				}
				if r.Method == "GET" {
					if r.URL.Query().Get("selector") != "gitset=prod" || strings.Contains(r.URL.Path, "Secret") {
						t.Fatal(r.URL)
					}
					if r.URL.Path != "/v1/objects/Service" || test.scenario == "created" || test.scenario == "other set" {
						fmt.Fprint(w, "[]")
						return
					}
					name := "web"
					if test.scenario == "orphan" {
						name = "old"
					}
					fmt.Fprintf(w, `[{"kind":"Service","name":%q,"uid":7,"version":11,"labels":{"gitset":"prod"}}]`, name)
					return
				}
				if r.Method != "POST" || r.URL.Path != "/v1/apply-checked" {
					t.Fatal(r.URL)
				}
				if r.URL.Query().Get("dry") != "1" {
					writes++
				}
				var req checkedApply
				if json.NewDecoder(r.Body).Decode(&req) != nil || len(req.Objects) != 1 || len(req.Expect) != 1 || req.GitSet != "prod" {
					t.Fatal("bad checked request")
				}
				action := test.scenario
				want := server.Match{UID: 7, Version: 11}
				if action == "orphan" || action == "created" || action == "other set" {
					want = server.Match{}
					action = "created"
				}
				if req.Expect["Service/web"] != want {
					t.Fatal(req.Expect)
				}
				if test.scenario == "other set" {
					http.Error(w, "private-value", 409)
					return
				}
				fmt.Fprintf(w, `[{"ref":"Service/web","action":%q}]`, action)
			})
			c := &api.Client{Addrs: []string{"http://cluster"}, HTTP: &http.Client{Transport: handlerTransport{h}}}
			var out strings.Builder
			err := drift(t.Context(), &out, c, []string{"-repo", repo, "-dir", "prod", "-set", "prod", "-approve", test.approve})
			if (err == nil) != test.ok || writes != test.writes || !strings.Contains(out.String(), test.output) || strings.Contains(out.String()+fmt.Sprint(err), "private-value") {
				t.Fatalf("writes %d out %q err %v", writes, out.String(), err)
			}
		})
	}
}
