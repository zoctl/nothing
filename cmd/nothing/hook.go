package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/server"
	"github.com/zoctl/nothing/internal/spec"
)

const hookPushUsage = "nothing hook -socket PATH -state DIR -repo OWNER/REPO -branch BRANCH -workflow WORKFLOW"
const hookUsage = hookPreviewUsage + "\n  " + hookPushUsage

var (
	hookRepo = regexp.MustCompile(`^[A-Za-z0-9-]+/[A-Za-z0-9_.-]+$`)
	hookSHA  = regexp.MustCompile(`^[0-9a-f]{40}$`)
)

type pushHook struct {
	repo, branch, workflow, state string
	secret                        []byte
	client                        *api.Client
	preview                       *hookPreview
}

const hookMintUsage = "nothing hook mint [-ttl 1h] (workflow/NAME/UID/GENERATION | preview/APP/APPROVAL) ACTOR"

func mintHook(out io.Writer, args []string) error {
	fs := flag.NewFlagSet("hook mint", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	ttl := fs.Duration("ttl", time.Hour, "credential lifetime")
	if fs.Parse(args) != nil || fs.NArg() != 2 {
		return errors.New("usage: " + hookMintUsage)
	}
	c, err := bearerClient("hook mint")
	if err != nil {
		return err
	}
	credential, err := server.PushToken(c.Token, fs.Arg(1), fs.Arg(0), *ttl)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(out, credential)
	return err
}

func hookCmd(ctx context.Context, out io.Writer, args []string) error {
	if len(args) > 0 && args[0] == "mint" {
		return mintHook(out, args[1:])
	}
	var h pushHook
	if len(args) > 0 && args[0] == "preview" {
		socket, err := h.parsePreview(args[1:])
		if errors.Is(err, flag.ErrHelp) {
			_, err = fmt.Fprintln(out, hookPreviewUsage)
			return err
		}
		if err != nil {
			return err
		}
		return h.listen(ctx, socket, hookPreviewClient)
	}
	fs := flag.NewFlagSet("hook", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	socket := fs.String("socket", "", "Unix socket")
	fs.StringVar(&h.state, "state", "", "private directory for replay markers")
	fs.StringVar(&h.repo, "repo", "", "exact GitHub repository")
	fs.StringVar(&h.branch, "branch", "", "exact branch name")
	fs.StringVar(&h.workflow, "workflow", "", "workflow to start")
	if err := fs.Parse(args); errors.Is(err, flag.ErrHelp) {
		fs.SetOutput(out)
		fs.PrintDefaults()
		return nil
	} else if err != nil || fs.NArg() != 0 || !hookRepo.MatchString(h.repo) ||
		h.branch == "" || strings.ContainsAny(h.branch, " *?[:~^\\") ||
		spec.ValidName(h.workflow, spec.MaxWorkflowName) != nil {
		return errors.New("usage: " + hookPushUsage)
	}
	return h.listen(ctx, *socket, hookClient)
}

func (h *pushHook) listen(ctx context.Context, socket string, client func() (*api.Client, error)) error {
	if !filepath.IsAbs(socket) || filepath.Clean(socket) != socket ||
		!hookDir(filepath.Dir(socket), 0027) || !hookDir(h.state, 0077) {
		return errors.New("hook needs absolute paths, a socket directory at most 0750 and a state directory at most 0700")
	}
	h.secret = []byte(os.Getenv("NOTHING_HOOK_SECRET"))
	if len(h.secret) < 32 {
		return errors.New("hook needs NOTHING_HOOK_SECRET (at least 32 bytes)")
	}
	var err error
	h.client, err = client()
	if err != nil {
		return err
	}
	if target := server.PushWorkflow(h.client.Token); target != "" && target != h.workflow {
		return errors.New("push grant is for another Workflow")
	}
	if h.preview != nil {
		if app, digest := server.PreviewTarget(h.client.Token); app != h.preview.request.App || digest != h.preview.request.Approval {
			return errors.New("preview grant is for another plan")
		}
	}
	l, err := net.Listen("unix", socket)
	if err != nil {
		return err
	}
	defer l.Close()
	if err := os.Chmod(socket, 0660); err != nil {
		return err
	}
	s := &http.Server{
		Handler: h, MaxHeaderBytes: 16 << 10,
		ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 4 * time.Second,
		WriteTimeout: 9 * time.Second, IdleTimeout: 10 * time.Second,
	}
	stop := context.AfterFunc(ctx, func() { s.Close() })
	defer stop()
	if err := s.Serve(l); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func hookDir(path string, forbidden os.FileMode) bool {
	st, err := os.Lstat(path)
	return filepath.IsAbs(path) && filepath.Clean(path) == path && err == nil && st.IsDir() && st.Mode().Perm()&forbidden == 0
}

// Never use cli(): it discovers the agent's cluster token. Use one server
// so a lost response can't cause a second POST to another server.
func hookClient() (*api.Client, error) {
	token := os.Getenv("NOTHING_RUN_TOKEN")
	b, err := hex.DecodeString(token)
	legacy := err == nil && len(b) == sha256.Size
	if !legacy && server.PushWorkflow(token) == "" || os.Getenv("NOTHING_TOKEN") != "" || os.Getenv("NOTHING_PREVIEW_TOKEN") != "" || token == os.Getenv("NOTHING_HOOK_SECRET") {
		return nil, errors.New("hook needs a separate NOTHING_RUN_TOKEN with NOTHING_TOKEN and NOTHING_PREVIEW_TOKEN unset")
	}
	return hookHTTPS(token)
}

func hookHTTPS(token string) (*api.Client, error) {
	addr := os.Getenv("NOTHING_ADDR")
	u, err := url.Parse(addr)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || strings.Contains(addr, ",") || addr != "https://"+u.Host {
		return nil, errors.New("hook needs one NOTHING_ADDR (https://HOST:PORT)")
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	if path := os.Getenv("NOTHING_CACERT"); path != "" {
		pool, err := caPool(path)
		if err != nil {
			return nil, errors.New("hook cannot load NOTHING_CACERT")
		}
		tr.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	}
	c := &http.Client{Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return &api.Client{Addrs: []string{addr}, Token: token, HTTP: c}, nil
}

// The cluster write can survive our host crashing. Persist the claim first.
func syncMarker(f *os.File, dir string) error {
	if err := errors.Join(f.Sync(), f.Close()); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}

func (h *pushHook) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost || r.RequestURI != "/github" {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	event := r.Header.Values("X-GitHub-Event")
	want := "push"
	if h.preview != nil {
		want = "pull_request"
		if len(r.Header.Values("Content-Type")) != 1 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
	}
	if err != nil || media != "application/json" || len(event) != 1 || event[0] != want {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if !errors.As(err, &tooLarge) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusRequestEntityTooLarge)
		return
	}
	mac := hmac.New(sha256.New, h.secret)
	mac.Write(body)
	sig := r.Header.Values("X-Hub-Signature-256")
	if len(sig) != 1 || !hmac.Equal([]byte(sig[0]), []byte("sha256="+hex.EncodeToString(mac.Sum(nil)))) {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	if h.preview != nil {
		h.servePreview(w, r, body)
		return
	}
	var push struct {
		Repository struct {
			FullName string `json:"full_name"`
			PushedAt int64  `json:"pushed_at"`
		} `json:"repository"`
		Ref     string `json:"ref"`
		After   string `json:"after"`
		Deleted *bool  `json:"deleted"`
	}
	if json.Unmarshal(body, &push) != nil || push.Deleted == nil || *push.Deleted ||
		!hookSHA.MatchString(push.After) || push.After == strings.Repeat("0", 40) {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if push.Repository.FullName != h.repo || push.Ref != "refs/heads/"+h.branch {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	age := time.Since(time.Unix(push.Repository.PushedAt, 0))
	if age > 5*time.Minute || age < -time.Minute {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	if !h.claim(w, body) {
		return
	}
	if err := startPush(r.Context(), h.client, h.workflow, push.After, ""); err != nil {
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	w.WriteHeader(http.StatusAccepted)
}

// GitHub signs the body, not X-GitHub-Delivery. Claim it before the
// POST and keep the marker even if the outcome is unknown.
func (h *pushHook) claim(w http.ResponseWriter, body []byte) bool {
	digest := sha256.Sum256(body)
	path := filepath.Join(h.state, hex.EncodeToString(digest[:]))
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0600)
	if errors.Is(err, os.ErrExist) {
		w.WriteHeader(http.StatusConflict)
		return false
	}
	if err != nil || syncMarker(f, h.state) != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return false
	}
	return true
}

func startPush(ctx context.Context, c *api.Client, workflow, commit, key string) error {
	path := "/v1/workflows/" + workflow + "/run"
	var req any = server.RunRequest{Inputs: map[string]string{"ref": commit}, Key: key}
	if strings.HasPrefix(c.Token, api.PushPrefix) {
		if server.PushWorkflow(c.Token) != workflow {
			return errors.New("push grant does not match Workflow")
		}
		path, req = "/v1/workflows/"+workflow+"/push", commit
	}
	var started server.RunStarted
	if err := c.DoWithin(ctx, 4*time.Second, http.MethodPost, path, req, &started); err != nil {
		return err
	}
	n, err := strconv.Atoi(strings.TrimPrefix(started.Run, workflow+"-"))
	if err != nil || n < 1 || started.Run != spec.RunName(workflow, n) {
		return errors.New("invalid workflow start response")
	}
	return nil
}
