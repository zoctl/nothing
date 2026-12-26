package main

import (
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/server"
)

func TestPostReceive(t *testing.T) {
	args := []string{"-workflow", "build", "-branch", "release/stable"}
	for _, commit := range []string{hookTestSHA, strings.Repeat("b", 64)} {
		old := strings.Repeat("a", len(commit))
		zero := strings.Repeat("0", len(commit))
		updates := zero + " " + old + " refs/tags/release/stable\n" +
			old + " " + commit + " refs/heads/release/stable\n" +
			old + " " + zero + " refs/heads/main\n"
		var calls int
		status := http.StatusOK
		h := testHook(t, func(w http.ResponseWriter, r *http.Request) {
			calls++
			if r.Method != "POST" || r.URL.String() != "https://cluster.example.com:4650/v1/workflows/build/run" || r.Header.Get("Authorization") != "Bearer "+server.RunToken("test", "build") {
				t.Error("unexpected destination or credentials")
			}
			if d, ok := r.Context().Deadline(); !ok || time.Until(d) > 4*time.Second {
				t.Error("missing run deadline")
			}
			if b, err := io.ReadAll(r.Body); err != nil || string(b) != `{"inputs":{"ref":"`+commit+`"},"key":"git:`+commit+`"}` {
				t.Error("expected only the commit as ref and key")
			}
			w.Header().Set("Location", "https://other.example.com/")
			w.WriteHeader(status)
			if status == http.StatusOK {
				io.WriteString(w, `{"run":"build-12","existing":true}`)
			} else {
				io.WriteString(w, "private response")
			}
		})
		for i, code := range []int{200, 202, 307, 401, 503} {
			status = code
			var out strings.Builder
			err := postReceive(t.Context(), strings.NewReader(updates), &out, args, func() (*api.Client, error) { return h.client, nil })
			if calls != i+1 || (err == nil) != (code == 200) || out.Len() != 0 || err != nil && strings.Contains(err.Error(), "private") {
				t.Fatalf("status %d: calls %d, err %v", code, calls, err)
			}
		}
	}
}

func TestPostReceiveFilter(t *testing.T) {
	const target = "refs/heads/main"
	zero := strings.Repeat("0", 40)
	newBranch := zero + " " + hookTestSHA + " " + target + "\n"
	if got, err := receivedCommit(strings.NewReader(newBranch), target); err != nil || got != hookTestSHA {
		t.Fatalf("new branch: %q, %v", got, err)
	}
	noClient := func() (*api.Client, error) { t.Fatal("unexpected client"); return nil, nil }
	args := []string{"-branch", "main", "-workflow", "build"}
	for _, ignored := range []string{
		hookTestSHA + " " + zero + " " + target + "\n",
		strings.Replace(newBranch, "heads", "tags", 1), strings.Replace(newBranch, "main", "Main", 1),
		strings.Replace(newBranch, "main", "main/next", 1),
	} {
		if err := postReceive(t.Context(), strings.NewReader(ignored), io.Discard, args, noClient); err != nil {
			t.Error(err)
		}
	}
	for i, bad := range []string{
		"", newBranch + newBranch, newBranch + "broken\n", newBranch + "\n", strings.TrimSuffix(newBranch, "\n"),
		newBranch + strings.Repeat("a", 1<<20) + "\n", newBranch + strings.Repeat("0", 64) + " " + strings.Repeat("a", 64) + " refs/tags/other\n",
		newBranch[1:], strings.Replace(newBranch, hookTestSHA, strings.ToUpper(hookTestSHA), 1),
		strings.Replace(newBranch, target, "main", 1), strings.Replace(newBranch, target, target+" extra", 1),
		strings.Replace(newBranch, target, target+"\x00", 1),
	} {
		if err := postReceive(t.Context(), strings.NewReader(bad), io.Discard, args, noClient); err == nil {
			t.Errorf("accepted malformed input %d", i)
		}
	}
	for _, branch := range []string{"", "-main", "refs/heads/main", "main*", "main/", "main..x", "main/.x", "main.lock", "main\n"} {
		if err := postReceive(t.Context(), strings.NewReader(newBranch), io.Discard, []string{"-branch", branch, "-workflow", "build"}, noClient); err == nil {
			t.Errorf("accepted branch %q", branch)
		}
	}
	t.Setenv("NOTHING_TOKEN", "must-not-use")
	if err := postReceive(t.Context(), strings.NewReader(newBranch), io.Discard, args, hookClient); err == nil {
		t.Error("accepted admin credentials")
	}
}
