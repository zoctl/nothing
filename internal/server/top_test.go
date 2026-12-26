package server

import (
	"encoding/json"
	"io"
	"net/http"
	"testing"
)

func TestTopPreservesCgroupCounters(t *testing.T) {
	m := &mem{h: map[string]http.Handler{"agent": http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `{"instances":[
			{"name":"old","cpu":42},
			{"name":"absent","cgroupCPU":{"id":"a"}},
			{"name":"null","cgroupCPU":{"id":"b","usageUsec":null}},
			{"name":"zero","cgroupCPU":{"id":"c","usageUsec":0}},
			{"name":"valid","cpu":1,"memory":500,"cgroupMemory":4294967296,"cgroupCPU":{"id":"d","usageUsec":9007199254740993}}
		]}`)
	})}}
	s := &Server{cfg: Config{Scheme: "http", HTTP: &http.Client{Transport: m}}}
	u, err := s.agentUsage(t.Context(), "agent", "n1")
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(TopNode{Node: "n1", Usage: u})
	if err != nil {
		t.Fatal(err)
	}
	var top TopNode
	if err := json.Unmarshal(body, &top); err != nil {
		t.Fatal(err)
	}
	in := top.Usage.Instances
	if in[0].CPU != 42 || in[0].CgroupCPU != nil || in[1].CgroupCPU.UsageUsec != nil || in[2].CgroupCPU.UsageUsec != nil ||
		*in[3].CgroupCPU.UsageUsec != 0 || *in[4].CgroupCPU.UsageUsec != 9007199254740993 ||
		in[0].CgroupMemory != nil || in[4].CgroupMemory == nil || *in[4].CgroupMemory != 1<<32 || in[4].Memory != 500 {
		t.Fatalf("counter changed in transit: %s", body)
	}
}
