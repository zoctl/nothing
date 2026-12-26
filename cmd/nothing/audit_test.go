package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/store"
)

func TestAuditCLI(t *testing.T) {
	body := `{"index":9,"unavailableThrough":7,"records":[{"index":8,"action":"create","actor":"admin","object":"Service/web"},{"index":8,"action":"create","actor":"admin","object":"Service/db"}]}`
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.URL.RequestURI() != "/v1/audit?since=7" {
			t.Fatal(r.URL)
		}
		w.Header().Set("X-Nothing-Index", "9")
		fmt.Fprint(w, body)
	})
	c := &api.Client{Addrs: []string{"http://cluster"}, HTTP: &http.Client{Transport: handlerTransport{h}}}
	var out bytes.Buffer
	args := []string{"--since", "7"}
	if err := audit(t.Context(), &out, c, args); err != nil {
		t.Fatal(err)
	}
	var page store.AuditPage
	if json.Unmarshal(out.Bytes(), &page) != nil || len(page.Records) != 2 || page.Index != 9 || page.UnavailableThrough != 7 {
		t.Fatal(out.String())
	}
	out.Reset()
	for _, bad := range [][]string{{"--since", ""}, {"--since=7", "--since=2"}, {"--since=7&since=0"}, {"--since=-1"}, {"extra"}} {
		if audit(t.Context(), &out, c, bad) == nil {
			t.Fatal(bad)
		}
	}
	for _, bad := range []string{`{}`, `{"index":8,"records":[]}`, `{"index":9,"unavailableThrough":8,"records":[]}`, `{"index":9,"records":[{"index":7}]}`, `{"index":9,"records":[{"index":9},{"index":8}]}`} {
		body = bad
		if audit(t.Context(), &out, c, args) == nil || out.Len() != 0 {
			t.Fatal("accepted inconsistent page", bad)
		}
	}
}
