package server

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/spec"
)

func checkUpgradeBeat(t *testing.T, s *Server, name string, fresh bool) {
	t.Helper()
	rec := call(t, s, "GET", "/v1/upgrade/status", tok, nil)
	var rows []api.UpgradeNode
	if rec.Code != 200 || rec.Header().Get("Cache-Control") != "no-store" || json.Unmarshal(rec.Body.Bytes(), &rows) != nil || len(rows) != 1 {
		t.Fatalf("upgrade status: %d, %d nodes", rec.Code, len(rows))
	}
	n := rows[0].Node
	if n == nil || n.Name != name || !n.Status.Ready || n.Status.Version != "v2" || rows[0].Fresh != fresh {
		t.Fatalf("expected ready %s, fresh=%t", name, fresh)
	}
}

func TestUpgradeHeartbeat(t *testing.T) {
	ss, _ := cluster(t, 3)
	s, f := leader(t, ss)
	beat := func() {
		t.Helper()
		if rec := call(t, s, "POST", "/v1/nodes/n1/heartbeat", tok, `{"status":{"version":"v2","supervisorVersion":"v2","installedVersion":"v2"}}`); rec.Code != 200 {
			t.Fatal(rec.Code)
		}
	}
	beat()
	checkUpgradeBeat(t, s, "n1", true)
	checkUpgradeBeat(t, f, "n1", true)
	if rec := call(t, s, "POST", "/v1/nodes/n1/spec", tok, `{"unschedulable":true}`); rec.Code != 200 {
		t.Fatal(rec.Code)
	}
	checkUpgradeBeat(t, s, "n1", false)
	idx := s.store.KindIndex(spec.KindNode)
	beat()
	checkUpgradeBeat(t, s, "n1", true)
	delete(ss, s.cfg.ID)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, _ = leader(t, ss)
	checkUpgradeBeat(t, s, "n1", false)
	beat()
	checkUpgradeBeat(t, s, "n1", true)
	if idx != s.store.KindIndex(spec.KindNode) {
		t.Fatal("unchanged heartbeat or upgrade check rewrote Node")
	}
	if rec := call(t, s, "GET", "/v1/upgrade/status", "", nil); rec.Code != 401 {
		t.Fatal(rec.Code)
	}
}

func TestUpgradeWithoutQuorum(t *testing.T) {
	ss, _ := cluster(t, 3)
	s, _ := leader(t, ss)
	if rec := call(t, s, "POST", "/v1/nodes/n1/heartbeat", tok, `{"status":{"version":"v2"}}`); rec.Code != 200 {
		t.Fatal(rec.Code)
	}
	checkUpgradeBeat(t, s, "n1", true)
	for _, other := range ss {
		if other != s {
			if err := other.Close(); err != nil {
				t.Fatal(err)
			}
		}
	}
	if rec := call(t, s, "GET", "/v1/upgrade/status", tok, nil); rec.Code != 503 {
		t.Fatalf("upgrade without quorum: %d", rec.Code)
	}
}

func TestUpgradeExpired(t *testing.T) {
	seen := time.Now()
	s := &Server{
		cfg:        Config{HeartbeatTTL: time.Minute},
		leaderTerm: 2, leaderSince: seen.Add(-time.Second),
		beats: map[string]time.Time{"n1": seen}, upgradeBeats: map[string]uint64{"n1": 4},
	}
	n := &spec.Node{Meta: spec.Meta{Name: "n1", Version: 4}, Status: spec.NodeStatus{Ready: true}}
	if !s.upgradeFreshLocked(n, 2, seen, nil) || s.upgradeFreshLocked(n, 2, seen.Add(time.Minute), nil) {
		t.Fatal("expected fresh heartbeat only before the timeout")
	}
}
