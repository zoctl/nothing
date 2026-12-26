package spec

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"
)

const repositoryYAML = `kind: Repository
name: prod
labels: {team: ops}
spec:
  url: https://example.org/infra.git
  branch: release/stable
  path: env/prod/
  interval: 10s
  mode: report
`

func TestRepositoryKind(t *testing.T) {
	if !slices.Contains(Kinds, KindRepository) || !slices.Contains(Applied, KindRepository) || slices.Contains(GitKinds, KindRepository) {
		t.Fatal("Repository must be applied, never imported from Git")
	}
	for _, name := range []string{"Repository", "repository", "repositories", "REPOSITORIES"} {
		if kind, ok := KnownKind(name); !ok || kind != KindRepository {
			t.Errorf("unknown kind %q", name)
		}
	}
	for _, n := range []int{50, 51} {
		doc := strings.Replace(repositoryYAML, "name: prod", "name: "+strings.Repeat("a", n), 1)
		if _, err := ParseYAML([]byte(doc)); (err == nil) != (n == 50) {
			t.Errorf("name length %d: %v", n, err)
		}
	}
}

func TestRepositoryRoundTrip(t *testing.T) {
	for _, tc := range []struct {
		mode, commit, url, interval string
		want                        time.Duration
	}{
		{"report", "", "https://example.org/infra.git", "10s", 10 * time.Second},
		{"approval", "", "ssh://git@example.org:2222/org/infra", "24h", 24 * time.Hour},
		{"sync", strings.Repeat("a", 40), "ssh://example.org/infra", "1m", time.Minute},
		{"sync", strings.Repeat("b", 64), "https://example.org/infra", "30s", 30 * time.Second},
	} {
		doc := strings.NewReplacer("report", tc.mode, "https://example.org/infra.git", tc.url, "10s", tc.interval).Replace(repositoryYAML)
		doc += "  approvedCommit: '" + tc.commit + "'\n  prune: false\n"
		var parser YAMLParser
		objects, err := parser.Parse([]byte(doc))
		if err != nil || len(objects) != 1 {
			t.Fatalf("%s: %v", tc.mode, err)
		}
		o := objects[0]
		r, err := Decode[RepositorySpec, struct{}](o)
		if err != nil {
			t.Fatal(err)
		}
		want := RepositorySpec{URL: tc.url, Branch: "release/stable", Path: "env/prod", Interval: Duration(tc.want), Mode: tc.mode, ApprovedCommit: tc.commit}
		if r.Ref() != "Repository/prod" || r.Labels["team"] != "ops" || r.Spec != want {
			t.Fatalf("unexpected Repository: %+v", r)
		}
		data, err := json.Marshal(r.Object())
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(data), `"url":`) || tc.commit != "" && !strings.Contains(string(data), `"approvedCommit":`) {
			t.Fatalf("unexpected JSON keys: %s", data)
		}
		again, err := ParseJSON(data)
		if err != nil || string(again.Spec) != string(o.Spec) {
			t.Fatalf("round trip: %s: %v", data, err)
		}
	}
}

func TestRepositoryRejectsInvalidYAML(t *testing.T) {
	id := strings.Repeat("a", 40)
	for _, tc := range []struct{ old, replacement string }{
		{"name:", "Name:"}, {"spec:", "Spec:"}, {"labels:", "Labels:"},
		{"{team: ops}", "null"}, {"team: ops", "team: null"}, {"team: ops", "gitset: prod"}, {"team: ops", "gitset: ''"},
		{"url: https://example.org/infra.git", ""}, {"url:", "URL:"},
		{"https://example.org", "http://example.org"}, {"https://example.org", "file:///tmp"},
		{"https://example.org", "https://sensitive@example.org"}, {"https://example.org", "ssh://git:sensitive@example.org"},
		{"https://example.org", "ssh://sensitive@example.org"}, {"infra.git", "infra.git?token=sensitive"},
		{"infra.git", "infra.git#sensitive"}, {"infra.git", "infra%2fsensitive"}, {"infra.git", "../infra.git"},
		{"branch: release/stable", ""}, {"release/stable", "HEAD"}, {"release/stable", "refs/heads/main"},
		{"release/stable", "main.lock"}, {"release/stable", "main..stable"}, {"release/stable", "-f"},
		{"path: env/prod/", ""}, {"env/prod/", "env/prod//"}, {"env/prod/", "env//prod"},
		{"env/prod/", "/prod"}, {"env/prod/", "../prod"}, {"env/prod/", "env/.GIT"}, {"env/prod/", strings.Repeat("x", 257)},
		{"interval: 10s", ""}, {"10s", "null"}, {"10s", "9.999s"}, {"10s", "24h1s"}, {"10s", "10000000000"},
		{"mode: report", ""}, {"report", "REPORT"}, {"report", "sync"}, {"report", "sync\n  approvedCommit: abc123"},
		{"report", "sync\n  approvedCommit: " + strings.ToUpper(id)},
		{"report", "report\n  approvedCommit: " + id}, {"report", "approval\n  approvedCommit: " + id},
	} {
		doc := strings.Replace(repositoryYAML, tc.old, tc.replacement, 1)
		if _, err := ParseYAML([]byte(doc)); err == nil || strings.Contains(err.Error(), "sensitive") {
			t.Errorf("replacing %q with %q: %v", tc.old, tc.replacement, err)
		}
	}
	for _, field := range []string{"prune: true", "prune: null", "approvedCommit: null", "Prune: false", "ApprovedCommit: ''", "Mode: report", "token: secret"} {
		if _, err := ParseYAML([]byte(repositoryYAML + "  " + field + "\n")); err == nil {
			t.Errorf("accepted %s", field)
		}
	}
}

func TestRepositoryCheckJSON(t *testing.T) {
	const base = `{"url":"https://example.org/infra.git","branch":"main","path":"prod","mode":"report","interval":"1m"`
	for _, extra := range []string{`"prune":null`, `"approvedCommit":null`, `"PRUNE":false`, `"Mode":"approval"`, `"other":1`} {
		raw := base + "," + extra + "}"
		o := &Object{Meta: Meta{Kind: KindRepository, Name: "prod"}, Spec: json.RawMessage(raw)}
		if err := Check(o); err == nil {
			t.Errorf("Check accepted %s", extra)
		}
		if _, err := ParseJSON([]byte(`{"kind":"Repository","name":"prod","spec":` + raw + "}")); err == nil {
			t.Errorf("ParseJSON accepted %s", extra)
		}
	}
}

func TestRepositoryGitRules(t *testing.T) {
	if ValidGitDir("env/prod/") || ValidGitBranch("main/") || GitRemoteProtocol("https://example.org/infra/") != "" {
		t.Error("only Repository path accepts a trailing slash")
	}
	if !ValidPushRef("refs/tags/release+1") || ValidGitBranch("release+1") || ValidPushRef("refs/heads/main.lock") {
		t.Error("post-receive refs and fetch branches have different constraints")
	}
}
