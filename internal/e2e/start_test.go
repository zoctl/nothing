package e2e

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// get asks one server, as an agent on its machine does.
func (c *cluster) get(id, path string) (int, string) {
	c.net.mu.Lock()
	h := c.net.handlers[id]
	c.net.mu.Unlock()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec.Code, rec.Body.String()
}

// A server that has just started holds the objects of its last snapshot,
// or none, until a leader tells it what's committed. It answered watches
// from them: the agent on its machine, which asks it first and started
// with it, ran the instances as they were then and left out the ones made
// since. It answers 503 until it has caught up, and the agent asks the
// next server.
func TestStartedServerAnswersNoReads(t *testing.T) {
	c := newCluster(t, 3)
	c.apply("kind: Config\nname: late\nspec: {data: {k: v}}\n")
	const s1 = "s1:4650"
	c.eventually("s1 has the config", 5*time.Second, func() error {
		if code, body := c.get(s1, "/v1/objects/Config"); code != 200 || !strings.Contains(body, `"late"`) {
			return fmt.Errorf("%d %s", code, body)
		}
		return nil
	})

	// Every server stops, and s1 starts with nobody to hear from.
	for _, id := range c.peers {
		c.stopServer(id)
	}
	c.startServer(s1)
	time.Sleep(500 * time.Millisecond)
	for _, path := range []string{"/v1/objects/Config", "/v1/objects/Config/late", "/v1/watch?kinds=Config", "/v1/top"} {
		if code, body := c.get(s1, path); code != http.StatusServiceUnavailable {
			t.Errorf("%s on a server that has heard from nobody: %d %s", path, code, body)
		}
	}
	if code, body := c.get(s1, "/v1/status"); code != 200 || !strings.Contains(body, `"caught_up":false`) {
		t.Errorf("status: %d %s", code, body)
	}
	if code, _ := c.get(s1, "/v1/metrics"); code != 200 {
		t.Errorf("metrics: %d", code)
	}

	// With the others back, its first answer has the config.
	for _, id := range c.peers[1:] {
		c.startServer(id)
	}
	c.eventually("s1 answers", 10*time.Second, func() error {
		code, body := c.get(s1, "/v1/watch?kinds=Config")
		if code == http.StatusServiceUnavailable {
			return fmt.Errorf("%d %s", code, body)
		}
		if code != 200 || !strings.Contains(body, `"late"`) {
			t.Fatalf("s1's first answer: %d %s", code, body)
		}
		return nil
	})
}
