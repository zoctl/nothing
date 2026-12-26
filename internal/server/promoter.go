package server

import (
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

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
	if !clusterKey(token) {
		return "", errors.New("promoter mint requires the cluster token")
	}
	if spec.ValidName(name, 63) != nil {
		return "", errors.New("promoter name must be a lower-case DNS label of up to 63 characters")
	}
	path := promotionTarget(fmt.Sprintf("route/%s/%d/%d", route, version, weight))
	if path == "" {
		return "", errors.New("need a Route name, positive version and weight from 1 to 100")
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

// A TLS listener isn't enough: followers must never forward the bearer
// through the temporary cleartext fallback used for cluster migrations.
func (s *Server) promoterTLS() bool {
	return s.cfg.Scheme == "https" && !s.cfg.PlainFallback
}

func promoterPolicy(r *http.Request, token, credential string, now int64) (grant, error) {
	invalid := errors.New("invalid promoter request")
	if r.TLS == nil || r.Method != http.MethodPost || r.URL.RawPath != "" || r.URL.RawQuery != "" ||
		r.URL.ForceQuery || r.ContentLength != 0 || len(r.TransferEncoding) != 0 {
		return grant{}, invalid
	}
	parts := strings.SplitN(r.URL.Path, "/", 8)
	if len(parts) != 7 || promotionTarget("route/"+parts[3]+"/"+parts[5]+"/"+parts[6]) != r.URL.Path {
		return grant{}, invalid
	}
	name, expires := verifyNamed(token, credential, PromoterPrefix, r.URL.Path, now, maxPromoterTTL)
	if name == "" {
		return grant{}, invalid
	}
	return grant{promoter: promotionGrant{name, expires}}, nil
}

func (g promotionGrant) bind(b *store.Batch) {
	b.Approver = g.name
	check := b.BeforeAppend
	b.BeforeAppend = func() error {
		if err := check(); err != nil {
			return err
		}
		if time.Now().Unix() >= g.expires {
			return store.ErrConflict
		}
		return nil
	}
}
