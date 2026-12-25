package server

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

const (
	observerPrefix = "observer-v1."
	maxObserverTTL = time.Hour
)

// ObserverToken signs a short-lived credential locally with the cluster token.
func ObserverToken(token, name string, ttl time.Duration) (string, error) {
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
	return signObserver(token, name, now.Unix(), now.Add(ttl).Unix()), nil
}

func clusterKey(token string) bool {
	return token != "" && strings.TrimSpace(token) == token && !IsWorkerToken(token) && !strings.HasPrefix(token, BackupPrefix) &&
		!strings.HasPrefix(token, "callback-v1.") && !strings.HasPrefix(token, observerPrefix)
}

func signObserver(token, name string, issued, expires int64) string {
	claims := fmt.Sprintf("%s%s.%d.%d", observerPrefix, name, issued, expires)
	m := hmac.New(sha256.New, []byte(token))
	m.Write([]byte("nothing " + claims))
	return claims + "." + hex.EncodeToString(m.Sum(nil))
}

func observerName(r *http.Request, token, credential string, now int64) string {
	if r.TLS == nil || r.Method != http.MethodGet || r.URL.RawPath != "" || r.URL.RawQuery != "" || r.URL.ForceQuery {
		return ""
	}
	switch r.URL.Path {
	case "/v1/status", "/v1/metrics", "/v1/targets":
	default:
		return ""
	}
	if !clusterKey(token) || len(credential) > 192 {
		return ""
	}
	fields := strings.Split(credential, ".")
	if len(fields) != 5 || spec.ValidName(fields[1], 63) != nil {
		return ""
	}
	issued, err := strconv.ParseInt(fields[2], 10, 64)
	if err != nil || issued <= 0 || issued > now {
		return ""
	}
	expires, err := strconv.ParseInt(fields[3], 10, 64)
	if err != nil || expires <= now || expires-issued > int64(maxObserverTTL/time.Second) {
		return ""
	}
	// Rebuild the entire credential to require one canonical encoding.
	want := signObserver(token, fields[1], issued, expires)
	if !hmac.Equal([]byte(credential), []byte(want)) {
		return ""
	}
	return fields[1]
}
