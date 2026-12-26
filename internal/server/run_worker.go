package server

import (
	"encoding/hex"
	"errors"
	"net/http"
	"strconv"
	"strings"

	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

// RunWorker reports a claim, not a credential. The provisioning machine
// installs and retires credentials separately on all servers.
type RunWorker struct {
	Run    string `json:"run"`
	Worker string `json:"worker"`
	Phase  string `json:"phase"`
}

func (s *Server) handleRunWorker(w http.ResponseWriter, r *http.Request, _ uint64, _ bool) {
	name, worker := r.PathValue("name"), r.PathValue("worker")
	pin := name + "/" + r.PathValue("uid")
	network := s.cfg.WorkerNetwork
	if !s.delegationTLS() || r.TLS == nil || network == nil || !network.Template.WorkspaceOnly {
		writeErr(w, 403, errors.New("requires HTTPS and a workspace-only worker network"))
		return
	}
	placement, ok := network.placement(worker)
	suffix := strings.TrimPrefix(worker, enrollmentPrefix+strings.ReplaceAll(placement.IP, ".", "-")+"-")
	_, decodeErr := hex.DecodeString(suffix)
	if !ok || suffix == worker || len(suffix) != 32 || decodeErr != nil || suffix != strings.ToLower(suffix) ||
		!validWorkspaceRun(pin) || r.URL.RawPath != "" || r.URL.RawQuery != "" || r.URL.ForceQuery ||
		r.ContentLength != 0 || len(r.TransferEncoding) != 0 || (r.Method != "GET" && r.Method != "POST") {
		writeErr(w, 400, errors.New("expected a pinned Run and enrolled worker without body or query"))
		return
	}
	var out RunWorker
	err := s.applyFresh(r.Context(), func() (*store.Batch, error) {
		o := s.store.Get(spec.KindRun, name)
		if o == nil || strconv.FormatUint(o.UID, 10) != r.PathValue("uid") {
			return nil, store.ErrConflict
		}
		run, err := spec.Decode[spec.WorkflowRunSpec, spec.WorkflowRunStatus](o)
		if err != nil || !run.Spec.Workspace || !run.Spec.DedicatedWorker || (run.Spec.Worker != "" && run.Spec.Worker != worker) || (run.Status.Node != "" && run.Status.Node != worker) {
			return nil, store.ErrConflict
		}
		out = RunWorker{Run: pin, Worker: worker, Phase: run.Status.Phase}
		if run.Spec.Cancel {
			out.Phase = spec.RunCancelled
		}
		if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/abort") {
			// Never recycle a claim. A failed setup may still have left a
			// machine and working credentials behind.
			if run.Spec.Worker != worker {
				return nil, store.ErrConflict
			}
			if run.Spec.Cancel || run.Status.Done() {
				return nil, nil
			}
			run.Spec.Cancel = true
			out.Phase = spec.RunCancelled
			return &store.Batch{Ops: []store.Op{store.Put(run.Object()).IfVersion(run.Version)}}, nil
		}
		owner := func() error {
			wf := s.store.Get(spec.KindWorkflow, run.Spec.Workflow)
			if wf == nil || wf.UID > run.UID || wf.Ref() != run.Owner {
				return store.ErrConflict
			}
			return nil
		}
		if err := owner(); err != nil {
			return nil, err
		}
		if r.Method == "GET" {
			if run.Spec.Worker == "" {
				return nil, store.ErrConflict
			}
			return nil, nil
		}
		if out.Phase != spec.RunRunning || run.Status.Node != "" {
			return nil, store.ErrConflict
		}
		if run.Spec.Worker == worker {
			return nil, nil
		}
		// Concurrent provisioners mint distinct names even for the same IP.
		// The loser must never invoke a hook, including on a retry.
		run.Spec.Worker = worker
		return &store.Batch{Ops: []store.Op{store.Put(run.Object()).IfVersion(run.Version)}, BeforeAppend: owner}, nil
	})
	if err != nil {
		writeErr(w, errCode(err), err)
		return
	}
	writeJSON(w, s.store.Index(), out)
}
