package server

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

func etcdDo(t *testing.T, h http.Handler, auth, path, body string) (int, map[string]any) {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("%s: %v: %s", path, err, rec.Body)
	}
	return rec.Code, out
}

// A token is only good for the password it was given for: changing a
// user's password takes back the tokens the old one got.
func TestEtcdTokenGoesWithThePassword(t *testing.T) {
	ss, _ := cluster(t, 1)
	s, _ := leader(t, ss)
	results(t, call(t, s, "POST", "/v1/apply", tok, "kind: Secret\nname: users\nspec: {data: {patroni: pw, pg.admin: pw2}}\n"))
	g := s.EtcdHandler(EtcdConfig{Users: "users"})
	key := `{"key":"` + base64.StdEncoding.EncodeToString([]byte("/x")) + `"}`
	token := func(name, pw string) string {
		code, out := etcdDo(t, g, "", "/v3/auth/authenticate", `{"name":"`+name+`","password":"`+pw+`"}`)
		tk, _ := out["token"].(string)
		if code != 200 || tk == "" {
			t.Fatalf("authenticate %s: %d %v", name, code, out)
		}
		return tk
	}
	old := token("patroni", "pw")
	if code, out := etcdDo(t, g, old, "/v3/kv/range", key); code != 200 {
		t.Fatalf("range with a token: %d %v", code, out)
	}
	// A name with a dot in it is a user like any other.
	if code, out := etcdDo(t, g, token("pg.admin", "pw2"), "/v3/kv/range", key); code != 200 {
		t.Fatalf("range as pg.admin: %d %v", code, out)
	}
	results(t, call(t, s, "POST", "/v1/apply", tok, "kind: Secret\nname: users\nspec: {data: {patroni: changed, pg.admin: pw2}}\n"))
	if code, out := etcdDo(t, g, old, "/v3/kv/range", key); code != http.StatusUnauthorized || out["error"] != errInvalidToken.Msg {
		t.Fatalf("the old password's token still works: %d %v", code, out)
	}
	if code, out := etcdDo(t, g, token("patroni", "changed"), "/v3/kv/range", key); code != 200 {
		t.Fatalf("range with the new token: %d %v", code, out)
	}
}

// The leader's keepalive times are only of leases there are.
func TestExpireLeasesForgetsRevoked(t *testing.T) {
	ss, _ := cluster(t, 1)
	s, _ := leader(t, ss)
	g := s.EtcdHandler(EtcdConfig{})
	for range 20 {
		code, out := etcdDo(t, g, "", "/v3/lease/grant", `{"TTL":60}`)
		id, _ := out["ID"].(string)
		if code != 200 || id == "" {
			t.Fatalf("grant: %d %v", code, out)
		}
		if code, out := etcdDo(t, g, "", "/v3/lease/revoke", `{"ID":"`+id+`"}`); code != 200 {
			t.Fatalf("revoke: %d %v", code, out)
		}
	}
	s.expireLeases(t.Context(), false)
	s.mu.Lock()
	n := len(s.leases)
	s.mu.Unlock()
	if n != 0 {
		t.Fatalf("%d keepalive times kept for leases that are gone", n)
	}
}

// A write through a follower's gateway is there for the next read on that
// gateway: Patroni puts its key and lists the cluster on one connection.
func TestEtcdReadsItsOwnWrites(t *testing.T) {
	ss, _ := cluster(t, 3)
	_, f := leader(t, ss)
	g := f.EtcdHandler(EtcdConfig{})
	// The gateway answers nothing until its server has caught up, and a
	// follower gets there a moment after the leader is ready.
	for deadline := time.Now().Add(5 * time.Second); !f.Raft().CaughtUp(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the follower never caught up")
		}
	}
	b64 := func(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }
	for i := range 40 {
		key := b64(fmt.Sprintf("/k/%d", i))
		code, out := etcdDo(t, g, "", "/v3/kv/put", `{"key":"`+key+`","value":"`+b64("v")+`"}`)
		if code != 200 {
			t.Fatalf("put %d: %d %v", i, code, out)
		}
		rev := out["header"].(map[string]any)["revision"].(string)
		code, out = etcdDo(t, g, "", "/v3/kv/range", `{"key":"`+key+`"}`)
		if code != 200 || out["count"] != "1" {
			t.Fatalf("put %d isn't there for the range after it: %d %v", i, code, out)
		}
		kv := out["kvs"].([]any)[0].(map[string]any)
		at, _ := strconv.Atoi(rev)
		if mod, _ := strconv.Atoi(kv["mod_revision"].(string)); mod == 0 || at < mod {
			t.Fatalf("put %d answered revision %d, before its own %d", i, at, mod)
		}
	}
}

// Whatever a client sends, the gateway answers: no panic, and JSON back.
func FuzzEtcd(f *testing.F) {
	paths := []string{"/v3/kv/range", "/v3/kv/put", "/v3/kv/deleterange", "/v3/kv/txn", "/v3/lease/grant",
		"/v3/lease/revoke", "/v3/lease/keepalive", "/v3/lease/timetolive", "/v3/kv/lease/timetolive", "/v3/maintenance/status",
		"/v3/cluster/member/list", "/v3/auth/authenticate", "/v3/kv/compaction", "/v3/kv/lease/revoke", "/v3/lease/leases"}
	f.Add(uint8(0), `{"key":"L3g=","range_end":"AA==","limit":"1"}`)
	f.Add(uint8(1), `{"key":"L3g=","value":"eQ==","lease":"0"}`)
	f.Add(uint8(3), `{"compare":[{"key":"L3g=","target":"CREATE","result":"EQUAL","create_revision":"0"}],"success":[{"request_put":{"key":"L3g=","value":"eQ=="}}],"failure":[{"request_range":{"key":"L3g="}},{"request_delete_range":{"key":"L3g=","range_end":"L3k="}}]}`)
	f.Add(uint8(4), `{"TTL":"5","ID":"7"}`)
	f.Add(uint8(5), `{"ID":"7"}`)
	f.Add(uint8(6), `{"ID":7}`)
	f.Add(uint8(7), `{"ID":"7","keys":true}`)
	ss, _ := cluster(f, 1)
	var s *Server
	for _, s = range ss {
	}
	for !s.Raft().Ready() {
		time.Sleep(10 * time.Millisecond)
	}
	g := s.EtcdHandler(EtcdConfig{})
	f.Fuzz(func(t *testing.T, which uint8, body string) {
		path := paths[int(which)%len(paths)]
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		rec := httptest.NewRecorder()
		g.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound && !json.Valid(rec.Body.Bytes()) {
			t.Fatalf("%s %s: %d %q", path, body, rec.Code, rec.Body)
		}
	})
}
