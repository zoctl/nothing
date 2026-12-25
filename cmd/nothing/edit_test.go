package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/spec"
)

// Run a real editor command, including a quoted argument and a file path
// with spaces. Record the path outside the edit directory to check cleanup.
func fakeEditor(t *testing.T, script string) string {
	t.Helper()
	dir := t.TempDir()
	tmp := filepath.Join(dir, "edit here")
	if err := os.Mkdir(tmp, 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TMPDIR", tmp)
	t.Setenv("NOTHING_EDITOR", "")
	t.Setenv("RECORD", filepath.Join(dir, "record"))
	file := filepath.Join(dir, "fake editor")
	body := `set -eu
[ "$1" = '--wait' ]
f=$2
printf '%s' "$f" > "$RECORD"
` + script
	if err := os.WriteFile(file, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf(`sh %q --wait`, file)
}

func TestEdit(t *testing.T) {
	const change = `sed 's/replicas: 2/replicas: 0/' "$f" > "$f.new"; mv "$f.new" "$f"`
	for _, tc := range []struct {
		name, script string
		dry          bool
		posts        int
		want         string
		failure      string
	}{
		{"change", change, false, 1, "Service/web changed\n", ""},
		{"dry", change, true, 1, "Service/web changed (dry run)\n", ""},
		{"quit", `:`, false, 0, "Service/web unchanged\n", ""},
		{"empty", `: > "$f"`, false, 0, "Service/web unchanged\n", ""},
		{"comment", `echo '# note' >> "$f"`, false, 0, "Service/web unchanged\n", ""},
		{"rename", `printf 'kind: Service\nname: other\nspec: {run: {exec: app}}\n' > "$f"`, false, 0, "", "original kind and name"},
		{"extra", `printf 'kind: Config\nname: first\n---\nkind: Config\nname: other\n' > "$f"`, false, 0, "", "exactly one"},
		{"invalid", `printf 'kind: Service\nname: web\ntypo: true\n' > "$f"`, false, 0, "", "typo"},
		{"editor failure", change + `; exit 1`, false, 0, "", "editor:"},
		{"labels", change, false, 0, "", "changed during"},
		{"recreated", change, false, 0, "", "changed during"},
		{"conflict", change, false, 1, "", "409"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			t.Setenv("VISUAL", "")
			t.Setenv("EDITOR", fakeEditor(t, tc.script))
			if tc.dry {
				t.Setenv("NOTHING_EDITOR", os.Getenv("EDITOR"))
				t.Setenv("VISUAL", "false")
			}
			objs, err := spec.ParseYAML([]byte("kind: Service\nname: web\nlabels: {team: ops}\nspec: {replicas: 2, run: {exec: app}}"))
			if err != nil {
				t.Fatal(err)
			}
			cur := objs[0]
			cur.UID, cur.Version, cur.Generation = 1, 5, 3
			cur.Status = json.RawMessage(`{"ready":2}`)
			cur.History = []spec.Revision{{Generation: 2, Spec: cur.Spec}}
			gets, posts := 0, 0
			h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == "GET" && r.URL.RequestURI() == "/v1/objects/Service/web":
					gets++
					if gets > 1 {
						cur.Version++ // A status write mustn't invalidate the edit.
						switch tc.name {
						case "labels":
							cur.Labels["team"] = "other"
						case "recreated":
							cur.UID++
						}
					}
					json.NewEncoder(w).Encode(cur)
				case r.Method == "POST" && r.URL.Path == "/v1/apply-checked":
					posts++
					q := r.URL.Query()
					if (q.Get("dry") == "1") != tc.dry {
						t.Errorf("query %s", r.URL)
					}
					var req struct {
						Objects []json.RawMessage
						Expect  map[string]struct{ UID, Version uint64 }
					}
					if err := json.NewDecoder(r.Body).Decode(&req); err != nil || len(req.Objects) != 1 || req.Expect[cur.Ref()].UID != 1 || req.Expect[cur.Ref()].Version != 6 {
						t.Fatalf("apply: %v, %v", req, err)
					}
					body := req.Objects
					o, err := spec.ParseJSON(body[0])
					if err != nil {
						t.Fatal(err)
					}
					s, err := spec.Decode[spec.ServiceSpec, spec.ServiceStatus](o)
					if err != nil || o.Ref() != "Service/web" || o.Labels["team"] != "ops" || s.Spec.ReplicaCount() != 0 {
						t.Fatalf("unexpected edit: %s (%v)", body[0], err)
					}
					if tc.name == "conflict" {
						http.Error(w, "generation changed", 409)
						return
					}
					fmt.Fprint(w, `[{"ref":"Service/web","action":"changed"}]`)
				default:
					t.Fatalf("unexpected %s %s", r.Method, r.URL)
				}
			})
			c := &api.Client{Addrs: []string{"http://cluster"}, HTTP: &http.Client{Transport: handlerTransport{h}}}
			var out bytes.Buffer
			args := []string{"svc/web"}
			if tc.dry {
				args = []string{"services", "web"}
			}
			err = edit(ctx, &out, c, args, tc.dry)
			if posts != tc.posts || out.String() != tc.want {
				t.Fatalf("%d posts, output %q, error %v", posts, out.String(), err)
			}
			b, e := os.ReadFile(os.Getenv("RECORD"))
			if e != nil {
				t.Fatal(e)
			}
			file := string(b)
			if tc.failure == "" {
				if err != nil {
					t.Fatal(err)
				}
				if _, e := os.Stat(filepath.Dir(file)); !os.IsNotExist(e) {
					t.Errorf("left edit directory: %v", e)
				}
			} else {
				if err == nil || !strings.Contains(err.Error(), tc.failure) || !strings.Contains(err.Error(), file) {
					t.Fatalf("bad recovery error: %v", err)
				}
				if b, e := os.ReadFile(file); e != nil || len(b) == 0 {
					t.Errorf("lost draft: %v", e)
				}
			}
		})
	}
}

func TestEditRetry(t *testing.T) {
	t.Setenv("EDITOR", "false")
	t.Setenv("VISUAL", fakeEditor(t, `if grep -q '^# .*typo' "$f"; then
 grep -q 'value: second' "$f"
 sed '/^typo:/d' "$f" > "$f.new"; mv "$f.new" "$f"
else
 printf 'kind: Config\nname: app\nspec: {data: {value: second}}\ntypo: true\n' > "$f"
fi`))
	o, err := editYAML(t.Context(), filepath.Join(t.TempDir(), "app.yaml"), []byte("kind: Config\nname: app\n"), "Config/app", true)
	if err != nil || o == nil || !bytes.Contains(o.Spec, []byte(`"second"`)) {
		t.Fatalf("retry: %v, %v", o, err)
	}
}

func TestEditRejectsBeforeRead(t *testing.T) {
	for _, arg := range []string{"secret/app", "nodes/server", "inst/web", "run/job", "bad/web", "svc/..", "svc"} {
		if err := edit(t.Context(), nil, nil, []string{arg}, false); err == nil {
			t.Errorf("accepted %s", arg)
		}
	}
}
