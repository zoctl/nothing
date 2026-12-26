package server

import (
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

const (
	PromoterPrefix = "promoter-v1."
	maxPromoterTTL = 15 * time.Minute
)

type promotionKey struct{}
type promotionGrant struct {
	name    string
	expires int64
}

// Sign the exact path, including the reviewed version and target. Another
// step of the same rollout needs a new credential even if this one is fresh.
func PromoterToken(token, name, route string, version uint64, weight int, ttl time.Duration) (string, error) {
	path := promotionTarget(fmt.Sprintf("route/%s/%d/%d", route, version, weight))
	if path == "" {
		return "", errors.New("need a Route name, positive version and weight from 1 to 100")
	}
	return mintPromoter(token, name, path, ttl)
}

func RollbackToken(token, name, resource string, ttl time.Duration) (string, error) {
	path := rollbackTarget(resource)
	if path == "" {
		return "", errors.New("expected service or route rollback scope: kind/name/uid/version/generation")
	}
	return mintPromoter(token, name, path, ttl)
}

func WorkflowStartToken(token, name, resource string, ttl time.Duration) (string, error) {
	path := workflowStartTarget(resource)
	if path == "" {
		return "", errors.New("expected workflow start scope: workflow/name/uid/version")
	}
	return mintPromoter(token, name, path, ttl)
}

func mintPromoter(token, name, path string, ttl time.Duration) (string, error) {
	if !clusterKey(token) {
		return "", errors.New("promoter mint requires the cluster token")
	}
	if spec.ValidName(name, 63) != nil {
		return "", errors.New("promoter name must be a lower-case DNS label of up to 63 characters")
	}
	if ttl < time.Second || ttl > maxPromoterTTL || ttl%time.Second != 0 {
		return "", errors.New("promoter ttl must be whole seconds from 1s to 15m")
	}
	now := time.Now()
	return signNamed(token, PromoterPrefix, name, path, now.Unix(), now.Add(ttl).Unix()), nil
}

func promotionTarget(resource string) string {
	f := strings.SplitN(resource, "/", 5)
	if len(f) != 4 || f[0] != "route" || spec.ValidName(f[1], 63) != nil {
		return ""
	}
	version, err := strconv.ParseUint(f[2], 10, 64)
	weight, werr := strconv.Atoi(f[3])
	if err != nil || version == 0 || strconv.FormatUint(version, 10) != f[2] ||
		werr != nil || weight < 1 || weight > 100 || strconv.Itoa(weight) != f[3] {
		return ""
	}
	return fmt.Sprintf("/v1/routes/%s/promote/%d/%d", f[1], version, weight)
}

func rollbackTarget(resource string) string {
	f := strings.SplitN(resource, "/", 6)
	if len(f) != 5 || (f[0] != "service" && f[0] != "route") {
		return ""
	}
	kind, _ := spec.KnownKind(f[0])
	var pins [3]uint64
	for i, field := range f[2:] {
		n, err := strconv.ParseUint(field, 10, 64)
		if err != nil || strconv.FormatUint(n, 10) != field {
			return ""
		}
		pins[i] = n
	}
	path, _ := api.RestorePath(kind, f[1], pins[0], pins[1], pins[2])
	return path
}

func workflowStartTarget(resource string) string {
	f := strings.SplitN(resource, "/", 5)
	if len(f) != 4 || f[0] != "workflow" {
		return ""
	}
	path, _ := checkedWorkflowStart(f[1], f[2], f[3])
	return path
}

func checkedWorkflowStart(name, uid, version string) (string, Match) {
	u, err := strconv.ParseUint(uid, 10, 64)
	v, verr := strconv.ParseUint(version, 10, 64)
	if err != nil || verr != nil || strconv.FormatUint(u, 10) != uid || strconv.FormatUint(v, 10) != version {
		return "", Match{}
	}
	path, _ := api.CheckedRunPath(name, u, v)
	return path, Match{UID: u, Version: v}
}

// A TLS listener isn't enough: followers must never forward the bearer
// through the temporary cleartext fallback used for cluster migrations.
func (s *Server) delegationTLS() bool {
	return s.cfg.Scheme == "https" && !s.cfg.PlainFallback
}

func promoterPolicy(r *http.Request, token, credential string, now int64) (grant, error) {
	invalid := errors.New("invalid promoter request")
	if r.TLS == nil || r.Method != http.MethodPost || r.URL.RawPath != "" || r.URL.RawQuery != "" ||
		r.URL.ForceQuery || len(r.TransferEncoding) != 0 {
		return grant{}, invalid
	}
	parts := strings.SplitN(r.URL.Path, "/", 10)
	var path string
	var permission string
	var maxBody int64
	switch len(parts) {
	case 4:
		permission = "stage"
		path = deploymentPath(parts[3])
		maxBody = 4096
	case 7:
		if parts[2] == "workflows" {
			permission = "run/" + parts[3]
			path, _ = checkedWorkflowStart(parts[3], parts[5], parts[6])
		} else {
			permission = "promote/" + parts[3]
			path = promotionTarget("route/" + parts[3] + "/" + parts[5] + "/" + parts[6])
		}
	case 8:
		permission = parts[2] + "/" + parts[3] + "/" + parts[4]
		resource := strings.Join(parts[3:], "/")
		switch parts[2] {
		case "scale":
			path = ScalePath(resource)
		case "deploy":
			path = DeployPath(resource)
			maxBody = maxDeployBody
		}
	case 9:
		permission = "rollback/" + strings.ToLower(parts[3]) + "/" + parts[4]
		path = rollbackTarget(strings.ToLower(parts[3]) + "/" + parts[4] + "/" + strings.Join(parts[6:], "/"))
	}
	if path == "" || path != r.URL.Path || r.ContentLength < 0 || r.ContentLength > maxBody {
		return grant{}, invalid
	}
	name, expires := verifyNamed(token, credential, PromoterPrefix, r.URL.Path, now, maxPromoterTTL)
	if name == "" {
		return grant{}, invalid
	}
	return grant{promoter: promotionGrant{name, expires}, permission: permission}, nil
}

func (g promotionGrant) bind(b *store.Batch) {
	b.Approver = g.name
	b.BeforeAppend = expiryGuard(g.expires, b.BeforeAppend)
}

func expiryGuard(expires int64, check func() error) func() error {
	return func() error {
		if check != nil {
			if err := check(); err != nil {
				return err
			}
		}
		if time.Now().Unix() >= expires {
			return store.ErrConflict
		}
		return nil
	}
}
