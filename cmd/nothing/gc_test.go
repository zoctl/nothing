package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/node"
)

func TestNodeGC(t *testing.T) {
	var asked string
	rep := node.GCReport{Images: []string{"containerd docker.io/library/nginx:latest"}, Instances: []string{"job-1", "job-2"}, Bytes: 3 << 20, Dry: true}
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked = r.Method + " " + r.URL.Path + "?" + r.URL.RawQuery
		json.NewEncoder(w).Encode(rep)
	})
	c := &api.Client{Addrs: []string{"http://cluster"}, HTTP: &http.Client{Transport: streamTransport{h}}}
	var out bytes.Buffer
	if err := nodeGC(context.Background(), &out, c, []string{"n1", "-dry", "-older", "1h"}); err != nil {
		t.Fatal(err)
	}
	if asked != "POST /v1/nodes/n1/gc?dry=1&older=1h0m0s" {
		t.Errorf("asked %s", asked)
	}
	want := "image containerd docker.io/library/nginx:latest\nfiles Instance/job-1\nfiles Instance/job-2\nwould remove 1 image, the files of 2 instances (3M of files)\n"
	if out.String() != want {
		t.Errorf("out:\n%s\nwant:\n%s", out.String(), want)
	}

	rep = node.GCReport{Errors: []string{"ctr images rm: busy"}}
	out.Reset()
	if err := nodeGC(context.Background(), &out, c, []string{"n1"}); err == nil || !strings.Contains(out.String(), "error ctr images rm: busy\nnothing to remove\n") {
		t.Errorf("errors: %v\n%s", err, out.String())
	}
	if asked != "POST /v1/nodes/n1/gc?" {
		t.Errorf("asked %s", asked)
	}
	if err := nodeGC(context.Background(), &out, c, nil); err == nil {
		t.Error("no node passed")
	}
}
