package server

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/spec"
)

const (
	observerPrefix = "observer-v1."
	maxObserverTTL = time.Hour
)

// ObserverToken signs a short-lived credential locally with the cluster token.
// Without an explicit list it issues the original monitoring credential.
func ObserverToken(token, name string, ttl time.Duration, reads ...string) (string, error) {
	if !clusterKey(token) {
		return "", errors.New("observer mint requires the cluster token")
	}
	if spec.ValidName(name, 63) != nil {
		return "", errors.New("observer name must be a lower-case DNS label of up to 63 characters")
	}
	if ttl < time.Second || ttl > maxObserverTTL || ttl%time.Second != 0 {
		return "", errors.New("observer ttl must be whole seconds from 1s to 1h")
	}
	now := time.Now()
	if reads == nil {
		return signObserver(token, name, now.Unix(), now.Add(ttl).Unix()), nil
	}
	if !validObserverReads(reads) {
		return "", errors.New("allow distinct reads from status, metrics, targets, events, upgrade/status and at most one pinned read: canary/NAME/UID/GENERATION or rotation/NAME/VERSION")
	}
	// Keep the TLS-only prefix. Older servers reject the suffix, and the
	// signature binds it so stripping it can't grant the default reads.
	scope := "~" + strings.Join(reads, "+")
	return signNamed(token, observerPrefix, name, scope, now.Unix(), now.Add(ttl).Unix()) + scope, nil
}

func validObserverReads(reads []string) bool {
	var pinned bool
	for i, read := range reads {
		switch read {
		case "status", "metrics", "targets", "events", "upgrade/status":
		default:
			_, rotation := api.ParseRotationRead(read)
			if _, err := api.ParseCanaryRead(read); pinned || (!rotation && err != nil) {
				return false
			}
			pinned = true
		}
		if slices.Contains(reads[:i], read) {
			return false
		}
	}
	return len(reads) != 0
}

// CanMint rejects recognizable scoped credentials. Only the server can
// verify that a locally configured key is the actual cluster token.
func CanMint(token string) bool { return clusterKey(token) }

func clusterKey(token string) bool {
	return token != "" && strings.TrimSpace(token) == token && !IsWorkerToken(token) && !strings.HasPrefix(token, BackupPrefix) &&
		!strings.HasPrefix(token, "callback-v1.") && !strings.HasPrefix(token, observerPrefix) && !strings.HasPrefix(token, PromoterPrefix) &&
		!strings.HasPrefix(token, api.NamespaceAdminPrefix) && !strings.HasPrefix(token, api.PushPrefix)
}

func signObserver(token, name string, issued, expires int64) string {
	return signNamed(token, observerPrefix, name, "", issued, expires)
}

func signNamed(token, prefix, name, scope string, issued, expires int64) string {
	claims := fmt.Sprintf("%s%s.%d.%d", prefix, name, issued, expires)
	m := hmac.New(sha256.New, []byte(token))
	m.Write([]byte("nothing " + claims + scope))
	return claims + "." + hex.EncodeToString(m.Sum(nil))
}

func observerName(r *http.Request, token, credential string, now int64) string {
	// Allow the longest name, all fixed reads and one full Route revision.
	if r.TLS == nil || r.Method != http.MethodGet || r.URL.RawPath != "" || r.URL.ForceQuery || len(credential) > 384 {
		return ""
	}
	reads := []string{"status", "metrics", "targets"}
	base, list, scoped := strings.Cut(credential, "~")
	var scope string
	if scoped {
		reads = strings.Split(list, "+")
		if !validObserverReads(reads) || r.ContentLength != 0 || len(r.TransferEncoding) != 0 {
			return ""
		}
		scope = "~" + list
	}
	read, ok := strings.CutPrefix(r.URL.Path, "/v1/")
	if !ok || !slices.Contains(reads, read) {
		return ""
	}
	name, _ := verifyNamed(token, base, observerPrefix, scope, now, maxObserverTTL)
	if name == "" {
		return ""
	}
	if r.URL.RawQuery != "" {
		if read != "events" {
			return ""
		}
		q, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil {
			return ""
		}
		for key, values := range q {
			if (key != "since" && key != "object") || len(values) != 1 {
				return ""
			}
		}
	}
	return name
}

func verifyNamed(token, credential, prefix, scope string, now int64, ttl time.Duration) (string, int64) {
	if !clusterKey(token) || len(credential) > 192 {
		return "", 0
	}
	fields := strings.Split(credential, ".")
	if len(fields) != 5 || spec.ValidName(fields[1], 63) != nil {
		return "", 0
	}
	issued, err := strconv.ParseInt(fields[2], 10, 64)
	if err != nil || issued <= 0 || issued > now {
		return "", 0
	}
	expires, err := strconv.ParseInt(fields[3], 10, 64)
	if err != nil || expires <= now || expires-issued > int64(ttl/time.Second) {
		return "", 0
	}
	// Rebuild the entire credential to require one canonical encoding.
	want := signNamed(token, prefix, fields[1], scope, issued, expires)
	if !hmac.Equal([]byte(credential), []byte(want)) {
		return "", 0
	}
	return fields[1], expires
}
