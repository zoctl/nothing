package node

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

// fakeImageCtr is a ctr that keeps images as files in a directory: pull
// makes one, rm removes it, and a run of redis sleeps until a task kill.
func fakeImageCtr(t *testing.T) (ctr, argsFile, images string) {
	dir := t.TempDir()
	argsFile = filepath.Join(dir, "args")
	images = filepath.Join(dir, "images")
	os.Mkdir(images, 0o755)
	ctr = filepath.Join(dir, "ctr")
	script := `#!/bin/sh
echo "$*" >> ` + argsFile + `
st=` + images + `
file() { echo "$1" | sed 's/^name==//; s#[/:@]#_#g'; }
case "$3 $4" in
"images ls") [ -f "$st/$(file "$6")" ] && echo "$6" | sed 's/^name==//' ;;
"images pull") touch "$st/$(file "$5")" ;;
"images rm") rm "$st/$(file "$6")" || exit 1 ;;
"tasks kill") [ -f "$st/pid" ] && kill -9 "$(cat "$st/pid")" 2>/dev/null ;;
esac
if [ "$3" = run ]; then
	case "$*" in *redis*) echo $$ > "$st/pid"; exec sleep 30 ;; esac
fi
exit 0
`
	if err := os.WriteFile(ctr, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return ctr, argsFile, images
}

// The gc removes an image the agent pulled once no run holds it, never one
// it found there, and never one a run still holds.
func TestGCImages(t *testing.T) {
	ctr, argsFile, images := fakeImageCtr(t)
	os.WriteFile(filepath.Join(images, "docker.io_library_busybox_1"), nil, 0o644) // imported by zgap
	f := newFakeAPI()
	a, _ := startAgent(t, f, ExecRuntime(), Containerd(ctr, "k8s.io"))
	f.put(instance("pulled-1", "  run: {image: nginx, runtime: containerd, exec: nginx}\n"))
	f.put(instance("there-1", "  run: {image: \"busybox:1\", runtime: containerd, exec: sh}\n"))
	f.put(instance("held-1", "  # service\n  run: {image: redis, runtime: containerd, exec: redis-server}\n  stop: {timeout: 1s}\n"))
	waitFor(t, "jobs", func() bool {
		return f.get("pulled-1").Phase == spec.PhaseSucceeded && f.get("there-1").Phase == spec.PhaseSucceeded &&
			f.get("held-1").Phase == spec.PhaseRunning
	})
	nginx, busybox, redis := "containerd docker.io/library/nginx:latest", "containerd docker.io/library/busybox:1", "containerd docker.io/library/redis:latest"
	waitFor(t, "the jobs to let go", func() bool {
		a.imgMu.Lock()
		defer a.imgMu.Unlock()
		return a.imgUse[nginx] == 0 && a.imgUse[busybox] == 0 && a.imgUse[redis] == 1
	})
	if rep := a.GC(context.Background(), GCOptions{Images: time.Hour, Files: -1}); len(rep.Images) != 0 {
		t.Fatalf("an hour's age removed %v", rep.Images)
	}
	rep := a.GC(context.Background(), GCOptions{Images: 0, Files: -1, Dry: true})
	if !slices.Equal(rep.Images, []string{nginx}) {
		t.Fatalf("dry %+v", rep)
	}
	if _, err := os.Stat(filepath.Join(images, "docker.io_library_nginx_latest")); err != nil {
		t.Fatal("a dry gc removed it")
	}
	rep = a.GC(context.Background(), GCOptions{Images: 0, Files: -1})
	if !slices.Equal(rep.Images, []string{nginx}) || len(rep.Errors) > 0 {
		t.Fatalf("gc %+v", rep)
	}
	b, _ := os.ReadFile(argsFile)
	if !strings.Contains(string(b), "-n k8s.io images rm --sync docker.io/library/nginx:latest\n") || strings.Count(string(b), "images rm") != 1 {
		t.Errorf("ctr calls:\n%s", b)
	}
	// The record outlives the agent: redis is in it, nginx no longer.
	var seen map[string]time.Time
	data, _ := os.ReadFile(filepath.Join(a.cfg.DataDir, "images.json"))
	if err := json.Unmarshal(data, &seen); err != nil {
		t.Fatal(err)
	}
	if _, ok := seen[redis]; !ok || len(seen) != 1 {
		t.Errorf("images.json %s", data)
	}
}

// The CRI plugin's sha256: ref goes with the image's last name, as ctr
// lists them, or it keeps the content on its own.
func TestRemoveImageCRIIDs(t *testing.T) {
	const ls = `REF                                     TYPE                                    DIGEST        SIZE     PLATFORMS   LABELS
docker.io/victoriametrics/vmagent:v1    application/vnd.oci.image.index.v1+json sha256:aaa    14.9 MiB linux/arm64 io.cri-containerd.image=managed
sha256:806f                             application/vnd.oci.image.index.v1+json sha256:aaa    14.9 MiB linux/arm64 io.cri-containerd.image=managed
docker.io/library/busybox:1             application/vnd.oci.image.index.v1+json sha256:bbb    887 KiB  linux/arm64 io.cri-containerd.image=managed
docker.io/library/busybox:latest        application/vnd.oci.image.index.v1+json sha256:bbb    887 KiB  linux/arm64 io.cri-containerd.image=managed
sha256:dd49                             application/vnd.oci.image.index.v1+json sha256:bbb    887 KiB  linux/arm64 io.cri-containerd.image=managed
`
	for image, want := range map[string][]string{
		"docker.io/victoriametrics/vmagent:v1": {"sha256:806f"},
		"docker.io/library/busybox:1":          nil, // busybox:latest has it still
		"docker.io/library/nginx:latest":       nil,
	} {
		if got := criIDs(ls, image); !slices.Equal(got, want) {
			t.Errorf("%s: %v, want %v", image, got, want)
		}
	}
	dir := t.TempDir()
	args := filepath.Join(dir, "args")
	os.WriteFile(filepath.Join(dir, "ls"), []byte(ls), 0o644)
	ctr := filepath.Join(dir, "ctr")
	os.WriteFile(ctr, []byte("#!/bin/sh\necho \"$*\" >> "+args+"\n[ \"$3 $4 $5\" = \"images ls \" ] && cat "+filepath.Join(dir, "ls")+"\nexit 0\n"), 0o755)
	if err := Containerd(ctr, "k8s.io").(imageRemover).RemoveImage(context.Background(), "docker.io/victoriametrics/vmagent:v1"); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(args); !strings.Contains(string(b), "-n k8s.io images rm --sync docker.io/victoriametrics/vmagent:v1 sha256:806f\n") {
		t.Errorf("ctr calls:\n%s", b)
	}
}

// A finished instance's files go but its logs, with the workspace only
// finished instances name; a running one's stay.
func TestGCFiles(t *testing.T) {
	f := newFakeAPI()
	a, _ := startAgent(t, f)
	job := instance("job-1", "  run: {exec: \"sh -c 'mkdir data && head -c 5000 /dev/zero > data/blob && echo ws > $NOTHING_WORKSPACE/x && echo done'\"}\n")
	in, _ := spec.Decode[spec.InstanceSpec, spec.InstanceStatus](job)
	in.Spec.Template.Workspace = "run-1"
	f.put(in.Object())
	f.put(instance("svc-1", "  # service\n  run: {exec: \"sh -c 'echo x > keep; exec sleep 30'\"}\n  stop: {timeout: 1s}\n"))
	waitFor(t, "the job", func() bool {
		return f.get("job-1").Phase == spec.PhaseSucceeded && f.get("svc-1").Phase == spec.PhaseRunning
	})
	waitFor(t, "the agent to see it finished", func() bool {
		a.mu.Lock()
		defer a.mu.Unlock()
		_, ok := a.finished["job-1"]
		return ok
	})
	dir := filepath.Join(a.cfg.DataDir, "instances")
	ws := filepath.Join(a.cfg.DataDir, "workspaces", "run-1")
	if _, err := os.Stat(filepath.Join(ws, "x")); err != nil {
		t.Fatalf("no workspace: %v", err)
	}
	if rep := a.GC(context.Background(), GCOptions{Images: -1, Files: time.Hour}); !rep.empty() {
		t.Fatalf("an hour's age removed %+v", rep)
	}

	h := a.Handler()
	call := func(q string) (int, GCReport) {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/agent/gc?"+q, nil))
		var rep GCReport
		json.Unmarshal(rec.Body.Bytes(), &rep)
		return rec.Code, rep
	}
	if code, _ := call("older=soon"); code != http.StatusBadRequest {
		t.Errorf("older=soon: %d", code)
	}
	code, rep := call("dry=1&older=0s")
	if code != http.StatusOK || !rep.Dry || !slices.Equal(rep.Instances, []string{"job-1"}) || !slices.Equal(rep.Workspaces, []string{"run-1"}) || rep.Bytes < 5000 {
		t.Fatalf("dry %d %+v", code, rep)
	}
	if _, err := os.Stat(filepath.Join(dir, "job-1", "data", "blob")); err != nil {
		t.Fatal("a dry gc removed it")
	}
	code, rep = call("older=0s")
	if code != http.StatusOK || !slices.Equal(rep.Instances, []string{"job-1"}) || !slices.Equal(rep.Workspaces, []string{"run-1"}) {
		t.Fatalf("gc %d %+v", code, rep)
	}
	left, _ := os.ReadDir(filepath.Join(dir, "job-1"))
	var names []string
	for _, e := range left {
		names = append(names, e.Name())
	}
	if !slices.Equal(names, []string{".logs", ".uid"}) {
		t.Errorf("left %v", names)
	}
	if got := readLog(t, a, "job-1", "main"); got != "done\n" {
		t.Errorf("log %q", got)
	}
	if _, err := os.Stat(ws); !os.IsNotExist(err) {
		t.Errorf("workspace: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "svc-1", "keep")); err != nil {
		t.Errorf("the service's files: %v", err)
	}
	if _, rep := call("older=0s"); !rep.empty() {
		t.Errorf("a second pass %+v", rep)
	}
}
