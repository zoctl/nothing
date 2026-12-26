package server

import (
	"bytes"
	"cmp"
	"errors"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

type operatorKey struct{}
type operatorBinding struct {
	role    string
	since   int64
	service bool
}
type operatorRoles struct {
	roles    map[string]map[string]bool
	bindings map[string]operatorBinding
	revoked  map[string]bool
}

func ValidateOperatorRoles(path, token string, secureServer bool) error {
	if path == "" {
		return nil
	}
	if !secureServer || !clusterKey(token) {
		return errors.New("operatorRolesFile requires a TLS server without plain fallback and a cluster token")
	}
	if new(operatorCache).load(path) == nil {
		return errors.New("operatorRolesFile needs a private regular file up to 1 MiB with valid roles, bindings and revocations")
	}
	return nil
}

func observerPermission(path string) string {
	read := strings.TrimPrefix(path, "/v1/")
	if kind, rest, _ := strings.Cut(read, "/"); kind == "canary" || kind == "rotation" {
		name, _, _ := strings.Cut(rest, "/")
		return "read/" + kind + "/" + name
	}
	return "read/" + read
}

func validPermission(p string) bool {
	action, target, _ := strings.Cut(p, "/")
	switch action {
	case "read":
		if kind, name, _ := strings.Cut(target, "/"); kind == "canary" || kind == "rotation" {
			return spec.ValidName(name, 63) == nil
		}
		return validObserverReads([]string{target})
	case "promote", "admin":
		return spec.ValidName(target, 63) == nil
	case "preview":
		return spec.ValidName(target, 20) == nil
	case "run", "push":
		return spec.ValidName(target, spec.MaxWorkflowName) == nil
	case "rollback":
		kind, name, _ := strings.Cut(target, "/")
		return (kind == "service" || kind == "route") && spec.ValidName(name, 63) == nil
	case "scale", "deploy":
		ns, name, _ := strings.Cut(target, "/")
		return spec.ValidName(ns, 63) == nil && spec.ValidName(name, 50) == nil
	default:
		return p == "stage"
	}
}

func parseOperatorRoles(data []byte) *operatorRoles {
	p := &operatorRoles{roles: map[string]map[string]bool{}, bindings: map[string]operatorBinding{}, revoked: map[string]bool{}}
	var hasServices bool
	for line := range strings.Lines(string(data)) {
		f := strings.Fields(line)
		if len(f) == 0 {
			continue
		}
		if len(f) < 2 {
			return nil
		}
		name := f[1]
		switch f[0] {
		case "role":
			if len(f) < 3 || spec.ValidName(name, 63) != nil || p.roles[name] != nil {
				return nil
			}
			rights := map[string]bool{}
			for _, right := range f[2:] {
				if rights[right] || !validPermission(right) {
					return nil
				}
				rights[right] = true
			}
			p.roles[name] = rights
		case "bind", "serviceAccount":
			if len(f) != 4 || spec.ValidName(name, 63) != nil || p.bindings[name].role != "" || spec.ValidName(f[2], 63) != nil {
				return nil
			}
			const utc = "2006-01-02T15:04:05Z"
			since, err := time.Parse(utc, f[3])
			if err != nil || since.IsZero() || since.Format(utc) != f[3] {
				return nil
			}
			service := f[0] == "serviceAccount"
			hasServices = hasServices || service
			p.bindings[name] = operatorBinding{role: f[2], since: since.Unix(), service: service}
		case "revoke":
			if len(f) != 2 || !hex256(name) || p.revoked[name] {
				return nil
			}
			p.revoked[name] = true
		default:
			return nil
		}
	}
	for name, b := range p.bindings {
		rights := p.roles[b.role]
		// Reserve the namespace on opt-in, not in legacy operator files.
		if rights == nil || hasServices && strings.HasPrefix(name, "sa-") != b.service {
			return nil
		}
		if b.service {
			if spec.ValidName(strings.TrimPrefix(name, "sa-"), 60) != nil {
				return nil
			}
			for right := range rights {
				switch right {
				case "read/status", "read/metrics", "read/targets":
				default:
					if len(rights) != 1 || !strings.HasPrefix(right, "deploy/") {
						return nil
					}
				}
			}
		}
	}
	return p
}

// Each replacement gets a new identity, even if the original policy is
// later restored. Never keep a last good policy after a failed read.
type operatorCache struct {
	mu      sync.Mutex
	data    []byte
	current atomic.Pointer[operatorRoles]
}

func (c *operatorCache) load(path string) *operatorRoles {
	c.mu.Lock()
	defer c.mu.Unlock()
	data, ok := readPrivatePolicy(path)
	if ok && bytes.Equal(data, c.data) && c.current.Load() != nil {
		return c.current.Load()
	}
	c.current.Store(nil)
	if !ok {
		return nil
	}
	c.data = data
	p := parseOperatorRoles(data)
	c.current.Store(p)
	return p
}

// Keep the HTTPS-only client prefixes. Neither legacy verifier accepts this
// suffix, and signing it in the scope prevents stripping it or adding it to
// an operator credential with the same name.
const serviceMarker = "~serviceAccount"

// Pin the binding and its complete permission set, not unrelated policy
// entries. A different role with identical permissions is still a change.
func (p *operatorRoles) serviceScope(name, path string) string {
	b := p.bindings[name]
	rights := p.roles[b.role]
	return serviceMarker + ":" + b.role + ":" + strconv.FormatInt(b.since, 10) + ":" +
		strings.Join(slices.Sorted(maps.Keys(rights)), "+") + ":" + path
}

func serviceTarget(path string) (prefix, permission string) {
	switch path {
	case "/v1/status", "/v1/metrics", "/v1/targets":
		return observerPrefix, observerPermission(path)
	}
	if resource, ok := strings.CutPrefix(path, deployPrefix); ok && DeployPath(resource) == path {
		fields := strings.SplitN(resource, "/", 3)
		return PromoterPrefix, "deploy/" + fields[0] + "/" + fields[1]
	}
	return "", ""
}

// ServiceAccountToken signs one monitoring read or one reviewed deploy locally.
func ServiceAccountToken(token, rolesFile, name, action, resource string, ttl time.Duration) (string, error) {
	if !clusterKey(token) {
		return "", errors.New("service-account mint requires the cluster token")
	}
	if ttl < time.Second || ttl > maxPromoterTTL || ttl%time.Second != 0 {
		return "", errors.New("service-account ttl must be whole seconds from 1s to 15m")
	}
	_, path := accessTarget(action, resource)
	prefix, permission := serviceTarget(path)
	if prefix == "" {
		return "", errors.New("expected one monitoring read or pinned Service deploy")
	}
	p := new(operatorCache).load(rolesFile)
	now := time.Now().Unix()
	if p == nil || !p.bindings[name].service || now < p.bindings[name].since || !p.roles[p.bindings[name].role][permission] {
		return "", errors.New("need an active serviceAccount binding allowing this action")
	}
	credential := signNamed(token, prefix, name, p.serviceScope(name, path), now, now+int64(ttl/time.Second)) + serviceMarker
	if p.revoked[tokenHash(credential)] {
		return "", errors.New("service-account credential already revoked")
	}
	return credential, nil
}

func (s *Server) serviceAccountPolicy(r *http.Request, credential string) (grant, error) {
	denied := errors.New("invalid service account request")
	if !s.delegationTLS() || r.TLS == nil || len(r.Header.Values("Authorization")) != 1 ||
		r.URL.RawPath != "" || r.URL.RawQuery != "" || r.URL.ForceQuery || len(r.TransferEncoding) != 0 {
		return grant{}, denied
	}
	prefix, permission := serviceTarget(r.URL.Path)
	switch prefix {
	case observerPrefix:
		if r.Method != http.MethodGet || r.ContentLength != 0 {
			return grant{}, denied
		}
	case PromoterPrefix:
		if !s.cfg.Audit || r.Method != http.MethodPost || r.ContentLength < 0 || r.ContentLength > maxDeployBody {
			return grant{}, denied
		}
	default:
		return grant{}, denied
	}
	base := strings.TrimSuffix(credential, serviceMarker)
	if len(base) > 192 || !strings.HasPrefix(base, prefix) {
		return grant{}, denied
	}
	name, _, _ := strings.Cut(strings.TrimPrefix(base, prefix), ".")
	p := s.operators.load(s.cfg.OperatorRolesFile)
	if p == nil || !p.bindings[name].service || !p.roles[p.bindings[name].role][permission] || p.revoked[tokenHash(credential)] {
		return grant{}, denied
	}
	actor, expires := verifyNamed(s.cfg.Token, base, prefix, p.serviceScope(name, r.URL.Path), time.Now().Unix(), maxPromoterTTL)
	if actor == "" {
		return grant{}, denied
	}
	g := grant{roles: p, permission: permission}
	if prefix == observerPrefix {
		g.observer = actor
	} else {
		g.promoter = promotionGrant{name: actor, expires: expires}
	}
	return g, nil
}

// The role only narrows an already verified signature. Other credentials
// have their own policies and cannot opt in by presenting an actor name.
func (s *Server) operatorPolicy() func(*http.Request) (grant, error) {
	base := apiPolicy(s.cfg.Token)
	if s.cfg.OperatorRolesFile == "" {
		return base
	}
	return func(r *http.Request) (grant, error) {
		credential, bearer := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if bearer && (strings.HasPrefix(credential, observerPrefix) || strings.HasPrefix(credential, PromoterPrefix)) && strings.HasSuffix(credential, serviceMarker) {
			return s.serviceAccountPolicy(r, credential)
		}
		var g grant
		var err error
		if bearer && strings.HasPrefix(credential, api.NamespaceAdminPrefix) {
			g, err = s.namespaceAdminPolicy(r, credential)
		} else if bearer && strings.HasPrefix(credential, api.PushPrefix) {
			g, err = s.pushPolicy(r, credential)
		} else {
			g, err = base(r)
		}
		name := cmp.Or(g.observer, g.promoter.name, g.admin.name, g.push.name)
		if err != nil || name == "" {
			return g, err
		}
		// All named formats have the same signed issue time field.
		fields := strings.SplitN(credential, ".", 4)
		if len(fields) != 4 {
			return grant{}, errors.New("invalid operator credential")
		}
		issued, err := strconv.ParseInt(fields[2], 10, 64)
		if err != nil {
			return grant{}, errors.New("invalid operator issue time")
		}
		p := s.operators.load(s.cfg.OperatorRolesFile)
		if p != nil {
			b := p.bindings[name]
			if !b.service && issued >= b.since && p.roles[b.role][g.permission] && !p.revoked[tokenHash(credential)] {
				g.roles = p
				return g, nil
			}
		}
		return grant{}, errors.New("operator permission denied")
	}
}

// Recheck after body reads and planning. Under the Raft lock only test
// whether a newer read invalidated this decision, never do file I/O.
func (s *Server) operatorGuard(p *operatorRoles, prior func() error) (func() error, error) {
	if p == nil || s.operators.load(s.cfg.OperatorRolesFile) != p {
		return nil, store.ErrConflict
	}
	return func() error {
		if prior != nil {
			if err := prior(); err != nil {
				return err
			}
		}
		if s.operators.current.Load() != p {
			return store.ErrConflict
		}
		return nil
	}, nil
}
