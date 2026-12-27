package server

import (
	"errors"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/spec"
)

const maxAdminTTL = 15 * time.Minute

type namespaceAdminKey struct{}
type namespaceAdmin struct {
	name, namespace string
	expires         int64
}

func NamespaceAdminToken(token, name, namespace string, ttl time.Duration) (string, error) {
	if !clusterKey(token) {
		return "", errors.New("admin mint requires the cluster token")
	}
	if spec.ValidName(name, 63) != nil || spec.ValidName(namespace, 63) != nil {
		return "", errors.New("admin name and namespace must be lower-case DNS labels of up to 63 characters")
	}
	if ttl < time.Second || ttl > maxAdminTTL || ttl%time.Second != 0 {
		return "", errors.New("admin ttl must be whole seconds from 1s to 15m")
	}
	now := time.Now()
	return signNamed(token, api.NamespaceAdminPrefix, name, "admin/"+namespace, now.Unix(), now.Add(ttl).Unix()), nil
}

// Only the namespace endpoints check every object against configured membership.
// Never map a named administrator to a cluster bearer, even on a follower.
func (s *Server) namespaceAdminPolicy(r *http.Request, credential string) (grant, error) {
	invalid := errors.New("invalid namespace administrator request")
	if !s.cfg.Audit || !s.delegationTLS() || r.TLS == nil || len(r.Header.Values("Authorization")) != 1 || r.URL.RawPath != "" || r.URL.ForceQuery {
		return grant{}, invalid
	}
	path, ok := strings.CutPrefix(r.URL.Path, "/v1/namespaces/")
	ns, op, _ := strings.Cut(path, "/")
	members, exists := s.cfg.Namespaces[ns]
	if !ok || !exists {
		return grant{}, invalid
	}
	switch r.Method {
	case http.MethodPost:
		if op != "apply" || r.URL.RawQuery != "" && r.URL.RawQuery != "dry=1" {
			return grant{}, invalid
		}
	case http.MethodGet:
		path, found := strings.CutPrefix(op, "objects/")
		kind, id, named := strings.Cut(path, "/")
		allowed := members.members(kind)
		if !found || len(allowed) == 0 || named && !slices.Contains(allowed, id) {
			return grant{}, invalid
		}
		// Don't admit a blocking watch that can outlast the grant.
		q, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil || r.ContentLength != 0 {
			return grant{}, invalid
		}
		for key, values := range q {
			if len(values) != 1 || !(key == "selector" || key == "wait" || key == "index" && values[0] == "0") {
				return grant{}, invalid
			}
		}
	default:
		return grant{}, invalid
	}
	permission := "admin/" + ns
	name, expires := verifyNamed(s.cfg.Token, credential, api.NamespaceAdminPrefix, permission, time.Now().Unix(), maxAdminTTL)
	if name == "" {
		return grant{}, invalid
	}
	return grant{admin: namespaceAdmin{name, ns, expires}, permission: permission}, nil
}
