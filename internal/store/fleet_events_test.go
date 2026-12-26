package store

import (
	"encoding/json"
	"slices"
	"testing"

	"github.com/zoctl/nothing/internal/spec"
)

func TestFleetMaintenanceDecisions(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		s := New()
		var index uint64
		commit := func(ops ...Op) {
			t.Helper()
			index++
			if r := apply(t, s, index, &Batch{DecisionEvents: enabled, Ops: ops}); r.Errors != nil {
				t.Fatal(r.Errors)
			}
		}
		commit(Put(obj(spec.KindJob, "fleet", `{"maintenance":{"nodes":["a","b"],"supervisorVersion":"v2"}}`)),
			Put(obj(spec.KindJob, "patch", `{"maintenance":{"nodes":["a"]}}`)))
		stage := func(name, raw string) {
			commit(Status(spec.KindJob, name, json.RawMessage(raw)))
		}
		stage("fleet", `{"maintenance":{"target":"a","stage":"restart"}}`)
		stage("fleet", `{"maintenance":{"target":"a","stage":"restart"},"message":"private"}`)
		stage("fleet", `{"maintenance":{"target":"a","stage":"settle"}}`)
		stage("fleet", `{"maintenance":{"target":"a","stage":"settle","since":"2026-03-01T12:00:00Z"}}`)
		stage("fleet", `{"maintenance":{"target":"a","stage":"restart"}}`)
		stage("fleet", `{"maintenance":{"target":"b","stage":"restart"}}`)
		stage("fleet", `{"maintenance":{"target":"b","stage":"settle"}}`)
		stage("fleet", `{"maintenance":{"completed":["a","b"]}}`)
		stage("patch", `{"maintenance":{"target":"a","stage":"verify"}}`)
		stage("patch", `{"maintenance":{"target":"a","stage":"restart"}}`)
		stage("patch", `{"maintenance":{"target":"a","stage":"settle","instance":"step"}}`)
		events, _ := s.ClusterEvents()
		var got, want []string
		for _, e := range events {
			if e.Type == "maintenance" {
				got = append(got, e.Object+":"+e.Decision+":"+e.Node)
			}
		}
		if enabled {
			want = []string{"Job/fleet:restart:a", "Job/fleet:settle:a", "Job/fleet:restart:a", "Job/fleet:restart:b", "Job/fleet:settle:b"}
		}
		if !slices.Equal(got, want) {
			t.Fatalf("decisionEvents=%t: got %v, want %v", enabled, got, want)
		}
	}
}

func TestFleetDecisionRestore(t *testing.T) {
	s := New()
	if err := s.Restore([]byte(`{"index":6,"events":[
		{"object":"Job/fleet","type":"maintenance","decision":"restart","node":"a"},
		{"object":"Job/fleet","type":"maintenance","decision":"settle","node":"b"},
		{"object":"Job/fleet","type":"maintenance","decision":"restart","node":"bad name"},
		{"object":"Job/fleet","type":"maintenance","decision":"settle"},
		{"object":"Job/fleet","type":"maintenance","decision":"private","node":"a"},
		{"object":"Instance/step","type":"maintenance","decision":"restart","node":"a"}
	]}`)); err != nil {
		t.Fatal(err)
	}
	got, _ := s.ClusterEvents()
	if len(got) != 2 || got[0].Decision != "restart" || got[0].Node != "a" || got[1].Decision != "settle" || got[1].Node != "b" {
		t.Fatal(got)
	}
}
