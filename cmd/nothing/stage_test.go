package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/server"
	"github.com/zoctl/nothing/internal/spec"
)

func TestStageCommand(t *testing.T) {
	var out bytes.Buffer
	sha := strings.Repeat("b", 40)
	approval := "2000000000." + strings.Repeat("c", 64)
	signature := base64.StdEncoding.EncodeToString(make([]byte, 64))
	calls := 0
	tamper := false
	transport := handlerTransport{http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		var p server.StageRequest
		if r.Method != "POST" || json.NewDecoder(r.Body).Decode(&p) != nil || p.Run != "build-3" || p.Commit != sha || p.Action != "attach" || p.Route != "web" || p.Host != "files.example.com" || strings.Join(p.Ingress, ",") != "a,b" {
			t.Fatal("unexpected request")
		}
		if p.Signature != signature {
			t.Fatal("missing signature")
		}
		plan := server.StagePlan{StageRequest: p, RunUID: 12, WorkflowGeneration: 3, Primary: "primary", PrimaryRevision: spec.ServiceRevision{UID: 4, Generation: 7}, Current: api.CanaryRevision{Name: "web", UID: 8, Generation: 1}, Candidate: "ci-web-12", CandidateUID: 22, SHA256: strings.Repeat("d", 64)}
		plan.Approval = approval
		plan.Deployment = plan.StageRequest.Deployment()
		want := server.StagePath
		if p.Approval != "" {
			want += "/" + plan.Deployment
		}
		if plan.Deployment == "" || r.URL.Path != want {
			t.Fatal("bad deployment path")
		}
		svc, err := plan.CandidateService()
		if err != nil {
			t.Fatal(err)
		}
		plan.ServiceSpec = svc.Spec
		plan.CanarySteps, plan.CanaryMetrics = plan.Traffic()
		if p.Approval == approval {
			plan.Applied = true
			plan.Check = "web/8/2"
		}
		if tamper && p.ProgressDeadline != nil {
			plan.CanaryMetrics.ProgressDeadline = 0
		} else if tamper {
			plan.CanarySteps[1].Manual = false
		}
		json.NewEncoder(w).Encode(plan)
	})}
	c := &api.Client{HTTP: &http.Client{Transport: transport}, Addrs: []string{"https://cluster.example.com"}, Token: "fixture"}
	run := func(extra ...string) error {
		out.Reset()
		args := []string{"attach", "-run", "build-3", "-commit", sha, "-route", "web", "-host", "files.example.com", "-signature", signature}
		return stageCmd(t.Context(), &out, append(args, extra...), func(string) (*api.Client, error) { return c, nil })
	}
	if run() == nil || run("-ingress", "a,a") == nil || run("-ingress", "a,b", "-approve", "") == nil || calls != 0 {
		t.Fatal("accepted invalid flags")
	}
	for _, v := range []string{"", "bad", "0s", "-1m", "4m"} {
		if run("-ingress", "a,b", "-progress-deadline", v) == nil || calls != 0 {
			t.Fatalf("accepted deadline %q", v)
		}
	}
	if run("-ingress", "a,b", "-progress-deadline", "30m", "-progress-deadline", "45m") == nil || calls != 0 {
		t.Fatal("accepted repeated deadline")
	}
	const jobs = "clone,verify,compile,pack,save"
	for _, flags := range [][]string{
		{"-workflow", ""}, {"-workflow", "build/prod"}, {"-workflow", "build", "-workflow", "build"},
		{"-jobs", "a,b,c,d"}, {"-jobs", "a,b,c,d,e,f"}, {"-jobs", "a,b,c,d,a"}, {"-jobs", "a,b,,d,e"},
		{"-jobs", jobs, "-jobs", jobs}, {"-jobs", jobs, "-migration", "pack"}, {"-migration", "test"},
		{"-migration", "bad name"}, {"-migration", "one", "-migration", "two"},
	} {
		if run(append([]string{"-ingress", "a,b"}, flags...)...) == nil || calls != 0 {
			t.Fatalf("accepted invalid selection %q", flags)
		}
	}
	if err := run("-ingress", "a,b"); err != nil || !strings.Contains(out.String(), approval) {
		t.Fatal("preview", err)
	}
	if err := run("-ingress", "a,b", "-approve", approval); err != nil || !strings.Contains(out.String(), "web/8/2") {
		t.Fatal("attach", err)
	}
	tamper = true
	if run("-ingress", "a,b") == nil || out.Len() != 0 || calls != 3 {
		t.Fatal("accepted missing promotion gate")
	}
	if run("-ingress", "a,b", "-progress-deadline", "30m") == nil || out.Len() != 0 || calls != 4 {
		t.Fatal("accepted missing deadline")
	}
	tamper = false
	if err := run("-ingress", "a,b", "-progress-deadline", "30m", "-approve", approval); err != nil || strings.Count(out.String(), `"30m0s"`) != 2 {
		t.Fatal("timed attach", err)
	}
	var plan server.StagePlan
	if err := run("-ingress", "a,b", "-workflow", "build", "-jobs", jobs, "-migration", "migrate", "-approve", approval); err != nil ||
		json.Unmarshal(out.Bytes(), &plan) != nil || plan.Workflow != "build" || strings.Join(plan.Jobs, ",") != jobs || plan.Migration != "migrate" {
		t.Fatal("variant attach", err, out.String())
	}
}

func TestStagePublish(t *testing.T) {
	t.Run("legacy", func(t *testing.T) { checkStagePublish(t, "build-7") })
	t.Run("variant", func(t *testing.T) {
		checkStagePublish(t, "build-prod-7", "-workflow", "build-prod", "-jobs", "clone,verify,compile,pack,save", "-migration", "migrate")
	})
}

func checkStagePublish(t *testing.T, runName string, options ...string) {
	parent := artifactStore(t)
	root := filepath.Join(parent, "www")
	if err := os.Mkdir(root, 0755); err != nil {
		t.Fatal(err)
	}
	const body = "reviewed package"
	path := write(t, "app.zgap", body)
	args := []string{"-run", runName, "-commit", strings.Repeat("b", 40), "-route", "web", "-host", "files.example.com", "-uid", "12", "-generation", "3"}
	args = append(args, options...)
	pub, key, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := stageCmd(t.Context(), &out, append(append([]string{"statement"}, args...), path), nil); err != nil {
		t.Fatal(err)
	}
	sig := base64.StdEncoding.EncodeToString(ed25519.Sign(key, out.Bytes()))
	flags := append(append([]string{"publish"}, args...), "-public-key", base64.StdEncoding.EncodeToString(der), "-signature", sig, "-dir", root)
	run := func(ctx context.Context, file string, extra ...string) error {
		out.Reset()
		return stageCmd(ctx, &out, append(append(flags, extra...), file), nil)
	}
	clean := func() {
		t.Helper()
		if entries, err := os.ReadDir(root); err != nil || len(entries) != 0 || out.Len() != 0 {
			t.Fatal("published unverified data")
		}
		if entries, err := os.ReadDir(parent); err != nil || len(entries) != 1 {
			t.Fatal("left staging files")
		}
	}
	for _, extra := range [][]string{
		{"-uid", "13"}, {"-route", "other"}, {"-host", "other.example.com"}, {"-migration", "other"},
		{"-public-key", base64.StdEncoding.EncodeToString(der)}, {"-dir", root}, {"-approve", "x"}, {"-signature", sig},
	} {
		if run(t.Context(), path, extra...) == nil {
			t.Fatalf("accepted %s override", extra[0])
		}
		clean()
	}
	link := filepath.Join(t.TempDir(), "www")
	if err := os.Symlink(root, link); err != nil {
		t.Fatal(err)
	}
	other, _, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	otherDER, err := x509.MarshalPKIXPublicKey(other)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ flag, value string }{
		{"-public-key", base64.StdEncoding.EncodeToString(otherDER)},
		{"-dir", link}, {"-dir", "."}, {"-dir", parent + "/../www"}, {"-public-key", "invalid"},
		{"-signature", base64.StdEncoding.EncodeToString(make([]byte, ed25519.SignatureSize))},
	} {
		bad := slices.Clone(flags)
		bad[slices.Index(bad, tc.flag)+1] = tc.value
		out.Reset()
		if stageCmd(t.Context(), &out, append(bad, path), nil) == nil {
			t.Fatalf("accepted invalid %s", tc.flag)
		}
		clean()
	}
	if err := os.Symlink(path, path+".link"); err != nil {
		t.Fatal(err)
	}
	for _, file := range []string{write(t, "altered", "tampered package"), path + ".link", root} {
		if run(t.Context(), file) == nil {
			t.Fatal("accepted invalid package")
		}
		clean()
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if !errors.Is(run(ctx, path), context.Canceled) {
		t.Fatal("ignored cancel")
	}
	clean()
	if err := os.Chmod(root, 0775); err != nil {
		t.Fatal(err)
	}
	if run(t.Context(), path) == nil {
		t.Fatal("accepted group-writable root")
	}
	clean()
	if err := os.Chmod(root, 0755); err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("%x.zgap", sha256.Sum256([]byte(body)))
	if err := run(t.Context(), path); err != nil || out.String() != "https://files.example.com/"+name+"\n" {
		t.Fatal("publish", err, out.String())
	}
	if !errors.Is(run(t.Context(), path), os.ErrExist) || out.Len() != 0 {
		t.Fatal("overwrote existing package")
	}
	if err := os.WriteFile(path, []byte("changed"), 0600); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(root, name)
	if b, err := os.ReadFile(dst); err != nil || string(b) != body {
		t.Fatal("wrong bytes")
	}
	if st, err := os.Lstat(dst); err != nil || st.Mode() != 0444 {
		t.Fatal("wrong mode")
	}
}

func TestStageStatement(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "app.zgap")
	if err := os.WriteFile(path, []byte("abc"), 0600); err != nil {
		t.Fatal(err)
	}
	sha := strings.Repeat("b", 40)
	args := []string{"statement", "-run", "build-7", "-commit", sha, "-route", "web", "-host", "files.example.com", "-uid", "12", "-generation", "3"}
	var out bytes.Buffer
	if err := stageCmd(t.Context(), &out, append(args, path), nil); err != nil {
		t.Fatal(err)
	}
	want := "nothing stage v1\nrun build-7\nuid 12\nworkflowGeneration 3\ncommit " + sha + "\nsha256 ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad\nhost files.example.com\nroute web\n"
	if out.String() != want {
		t.Fatal("wrong statement", out.String())
	}
	out.Reset()
	variant := append(args, "-workflow", "build", "-jobs", "clone,verify,compile,pack,save", "-migration", "migrate", path)
	want = strings.Replace(want, "stage v1", "stage v2", 1) + "workflow build\njobs clone,verify,compile,pack,save\nmigration migrate\n"
	if err := stageCmd(t.Context(), &out, variant, nil); err != nil || out.String() != want {
		t.Fatal("wrong variant statement", err, out.String())
	}
	if err := os.Symlink(path, path+".link"); err != nil {
		t.Fatal(err)
	}
	for _, extra := range [][]string{{path + ".link"}, {dir}, {"-uid", "0", path}, {"-approve", "x", path}, {"-signature", "x", path}} {
		out.Reset()
		if stageCmd(t.Context(), &out, append(args, extra...), nil) == nil || out.Len() != 0 {
			t.Fatal("accepted invalid signing input")
		}
	}
}
