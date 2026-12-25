package main

import (
	"fmt"
	"github.com/zoctl/nothing/internal/api"
	"io"
	"net/http"
	"testing"
	"testing/synctest"
)

func TestGuard(t *testing.T) {
	for _, tc := range []struct {
		name     string
		ready    int
		post, ok bool
	}{{"ready", 1, false, true}, {"stuck", 0, true, false}, {"recreated", 0, false, false}, {"error", 0, false, false}, {"recovering", 0, false, false}} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				reads, posts := 0, 0
				h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == "POST" {
						posts++
						if r.URL.Path != "/v1/objects/Service/web/rollback/7/2" {
							t.Fatal(r.URL)
						}
						fmt.Fprint(w, `{}`)
						return
					}
					reads++
					uid, ready := 7, tc.ready
					if reads > 1 && tc.name == "recreated" {
						uid++
					}
					if reads > 1 && tc.name == "error" {
						w.WriteHeader(403)
						return
					}
					if reads == 3 && tc.name == "recovering" {
						ready = 1
					}
					fmt.Fprintf(w, `{"kind":"Service","name":"web","uid":%d,"generation":2,"status":{"generation":2,"replicas":1,"updated":1,"ready":%d}}`, uid, ready)
				})
				c := &api.Client{Addrs: []string{"http://cluster"}, HTTP: &http.Client{Transport: handlerTransport{h}}}
				err := guardRollout(t.Context(), io.Discard, c, []string{"-generation", "2", "-timeout", "4s", "-observe", "2s", "web"})
				if (err == nil) != tc.ok || (posts == 1) != tc.post || posts > 1 || reads < 2 {
					t.Fatalf("reads=%d posts=%d err=%v", reads, posts, err)
				}
			})
		})
	}
}
