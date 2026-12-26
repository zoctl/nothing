package server

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

const deployPrefix = "/v1/deploy/"
const MaxDeployManifest = 1 << 20
const maxDeployBody = 2 + 4*((MaxDeployManifest+2)/3) // JSON string of base64

// MatchDeployManifest checks the bytes, not a re-encoded YAML document.
func MatchDeployManifest(raw []byte, digest string) bool {
	return len(raw) > 0 && len(raw) <= MaxDeployManifest && fmt.Sprintf("%x", sha256.Sum256(raw)) == digest
}

func DeployPath(resource string) string {
	if !hex256(serviceAction(resource)) {
		return ""
	}
	return deployPrefix + resource
}

func DeployToken(token, name, resource string, ttl time.Duration) (string, error) {
	path := DeployPath(resource)
	if path == "" {
		return "", errors.New("expected NAMESPACE/SERVICE/UID/VERSION/SHA256")
	}
	return mintPromoter(token, name, path, ttl)
}

func (s *Server) allowsDeploy(path string, grant promotionGrant) bool {
	scope, ok := strings.CutPrefix(path, deployPrefix)
	if !ok || DeployPath(scope) != path || !s.delegationTLS() {
		return false
	}
	fields := strings.Split(scope, "/")
	ns := s.cfg.Namespaces[fields[0]]
	return slices.Contains(ns.Services, fields[1]) && (grant.name == "" || slices.Contains(ns.Deployers, grant.name))
}

func (s *Server) handleDeploy(w http.ResponseWriter, r *http.Request) {
	grant, delegated := r.Context().Value(promotionKey{}).(promotionGrant)
	if r.TLS == nil || !delegated && !s.adminBearer(r) || !s.allowsDeploy(r.URL.Path, grant) {
		writeErr(w, 403, errors.New("deploy not allowed"))
		return
	}
	if r.URL.RawPath != "" || r.URL.RawQuery != "" || r.URL.ForceQuery || r.ContentLength <= 0 || r.ContentLength > maxDeployBody || len(r.TransferEncoding) != 0 {
		writeErr(w, 400, errors.New("expected one manifest with known length and no query"))
		return
	}
	// Authenticate the exact reviewed bytes before parsing any supplied YAML.
	body, err := io.ReadAll(io.LimitReader(r.Body, maxDeployBody+1))
	var raw []byte
	if err != nil || int64(len(body)) != r.ContentLength || body[0] != '"' ||
		json.Unmarshal(body, &raw) != nil || !MatchDeployManifest(raw, r.PathValue("digest")) {
		writeErr(w, 400, errors.New("expected the reviewed manifest"))
		return
	}
	objs, err := spec.ParseYAML(raw)
	name := r.PathValue("name")
	if err != nil || len(objs) != 1 || objs[0].Kind != spec.KindService || objs[0].Name != name || !stageTarget(objs[0]) {
		writeErr(w, 400, errors.New("expected one unmanaged Service matching the grant"))
		return
	}
	o := objs[0]
	cur := s.store.Get(spec.KindService, name)
	if !stageTarget(cur) || r.PathValue("uid") != strconv.FormatUint(cur.UID, 10) || r.PathValue("version") != strconv.FormatUint(cur.Version, 10) {
		writeErr(w, 409, errors.New("review a current unmanaged Service"))
		return
	}
	if s.sameSpec(cur, o) {
		writeErr(w, 400, errors.New("deploy requires a changed Service spec"))
		return
	}
	b := &store.Batch{Ops: []store.Op{store.Put(o).IfVersion(cur.Version)}, Atomic: true}
	if delegated {
		grant.bind(b)
	}
	res, err := s.apply(r.Context(), b)
	if err != nil {
		writeErr(w, errCode(err), err)
		return
	}
	updated := res.Objects[0]
	writeJSON(w, updated.Version, ApplyResult{Ref: updated.Ref(), Action: "changed", Generation: updated.Generation})
}
