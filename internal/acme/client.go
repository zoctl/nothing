// Package acme obtains a public ingress certificate for one configured DNS name.
package acme

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

// One serial RFC 8555 exchange per attempt. Don't follow redirects, sign
// cross-origin requests or share a transport with the cluster API.
type client struct {
	http                         *http.Client
	origin, nonceURL, nonce, kid string
	key                          *ecdsa.PrivateKey
	jwk                          json.RawMessage
}

func origin(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Fragment != "" || u.String() != raw {
		return ""
	}
	return u.Scheme + "://" + u.Host
}

var encode = base64.RawURLEncoding.EncodeToString

func digest(b []byte) []byte { d := sha256.Sum256(b); return d[:] }

// JWK members must be in lexical order for the RFC 7638 thumbprint.
func publicKey(k *ecdsa.PrivateKey) (json.RawMessage, error) {
	b, err := k.PublicKey.Bytes()
	if err != nil {
		return nil, err
	}
	return json.Marshal(map[string]string{"crv": "P-256", "kty": "EC", "x": encode(b[1:33]), "y": encode(b[33:])})
}

func (c *client) signed(endpoint string, payload any) ([]byte, error) {
	protected := map[string]any{"alg": "ES256", "nonce": c.nonce, "url": endpoint}
	if c.kid == "" {
		protected["jwk"] = c.jwk
	} else {
		protected["kid"] = c.kid
	}
	header, err := json.Marshal(protected)
	if err != nil {
		return nil, err
	}
	var body []byte // POST-as-GET is empty, challenge acknowledgement is {}.
	if payload != nil {
		body, err = json.Marshal(payload)
		if err != nil {
			return nil, err
		}
	}
	h, p := encode(header), encode(body)
	r, s, err := ecdsa.Sign(rand.Reader, c.key, digest([]byte(h+"."+p)))
	if err != nil {
		return nil, err
	}
	sig := make([]byte, 64)
	r.FillBytes(sig[:32])
	s.FillBytes(sig[32:])
	return json.Marshal(map[string]string{"protected": h, "payload": p, "signature": encode(sig)})
}

var badNonce = errors.New("ACME bad nonce")

func (c *client) request(ctx context.Context, method, endpoint string, body []byte) (http.Header, []byte, error) {
	if c.origin == "" || origin(endpoint) != c.origin {
		return nil, nil, errors.New("invalid ACME endpoint")
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, nil, errors.New("invalid ACME request")
	}
	if method == http.MethodPost {
		req.Header.Set("Content-Type", "application/jose+json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, nil, errors.New("ACME transport failure")
	}
	defer resp.Body.Close()
	c.nonce = resp.Header.Get("Replay-Nonce")
	const limit = 256 << 10
	b, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil || len(b) > limit {
		return nil, nil, errors.New("invalid ACME response")
	}
	switch resp.StatusCode {
	case 200, 201, 204:
		return resp.Header, b, nil
	case 400:
		var problem struct{ Type string }
		if json.Unmarshal(b, &problem) == nil && problem.Type == "urn:ietf:params:acme:error:badNonce" {
			return nil, nil, badNonce
		}
	}
	return nil, nil, &httpError{resp.StatusCode, retryAfter(resp.Header)}
}

func (c *client) post(ctx context.Context, endpoint string, payload, result any) (http.Header, error) {
	for attempt := 0; attempt < 2; attempt++ {
		if c.nonce == "" {
			if _, _, err := c.request(ctx, "HEAD", c.nonceURL, nil); err != nil {
				return nil, err
			}
			if c.nonce == "" {
				return nil, errors.New("missing ACME nonce")
			}
		}
		signed, err := c.signed(endpoint, payload)
		if err != nil {
			return nil, err
		}
		h, b, err := c.request(ctx, "POST", endpoint, signed)
		if err == badNonce {
			continue
		}
		if err != nil {
			return nil, err
		}
		if out, ok := result.(*[]byte); ok {
			*out = b
		} else if result != nil && json.Unmarshal(b, result) != nil {
			return nil, errors.New("invalid ACME JSON")
		}
		return h, nil
	}
	return nil, badNonce
}

type httpError struct {
	status int
	retry  time.Duration
}

func (e *httpError) Error() string { return fmt.Sprintf("ACME HTTP %d", e.status) }

func retryAfter(h http.Header) time.Duration {
	delay := 3 * time.Second
	v := h.Get("Retry-After")
	if n, err := strconv.ParseUint(v, 10, 32); err == nil {
		delay = time.Duration(n) * time.Second
	} else if t, err := http.ParseTime(v); err == nil {
		delay = time.Until(t)
	}
	return max(delay, time.Second)
}

func wait(ctx context.Context, h http.Header) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(retryAfter(h)):
		return nil
	}
}

type order struct {
	Status, Finalize, Certificate string
	Authorizations                []string
}

func (c *client) issue(ctx context.Context, m *Manager, csr []byte) ([]byte, error) {
	_, data, err := c.request(ctx, "GET", m.cfg.Directory, nil)
	if err != nil {
		return nil, err
	}
	var dir struct{ NewAccount, NewNonce, NewOrder string }
	if json.Unmarshal(data, &dir) != nil {
		return nil, errors.New("invalid ACME directory")
	}
	c.nonceURL = dir.NewNonce
	var account struct{ Status string }
	h, err := c.post(ctx, dir.NewAccount, map[string]bool{"termsOfServiceAgreed": true}, &account)
	if err != nil {
		return nil, fmt.Errorf("account: %w", err)
	}
	c.kid = h.Get("Location")
	if account.Status != "valid" || origin(c.kid) != c.origin {
		return nil, errors.New("invalid ACME account")
	}
	var o order
	h, err = c.post(ctx, dir.NewOrder, map[string]any{"identifiers": []map[string]string{{"type": "dns", "value": m.cfg.Host}}}, &o)
	if err != nil {
		return nil, fmt.Errorf("order: %w", err)
	}
	loc := h.Get("Location")
	if origin(loc) != c.origin {
		return nil, errors.New("invalid ACME order URL")
	}
	if o.Status == "pending" {
		if len(o.Authorizations) != 1 {
			return nil, errors.New("expected one ACME authorization")
		}
		if err := c.authorize(ctx, m, o.Authorizations[0]); err != nil {
			return nil, fmt.Errorf("authorization: %w", err)
		}
		o = order{}
		h, err = c.post(ctx, loc, nil, &o)
		if err != nil {
			return nil, err
		}
	}
	finalized := false
	for {
		switch {
		case o.Status == "ready" && !finalized:
			endpoint := o.Finalize
			o = order{}
			finalized = true
			h, err = c.post(ctx, endpoint, map[string]string{"csr": encode(csr)}, &o)
		case o.Status == "pending" && !finalized, o.Status == "processing" && finalized:
			if err = wait(ctx, h); err != nil {
				return nil, err
			}
			o = order{}
			h, err = c.post(ctx, loc, nil, &o)
		case o.Status == "valid" && finalized:
			var chain []byte
			_, err = c.post(ctx, o.Certificate, nil, &chain)
			return chain, err
		default:
			return nil, errors.New("unexpected ACME order status")
		}
		if err != nil {
			return nil, err
		}
	}
}

func (c *client) authorize(ctx context.Context, m *Manager, endpoint string) error {
	defer m.challenge.Store(nil)
	for {
		var a struct {
			Status     string
			Wildcard   bool
			Identifier struct{ Type, Value string }
			Challenges []struct{ Type, URL, Token string }
		}
		h, err := c.post(ctx, endpoint, nil, &a)
		if err != nil {
			return err
		}
		if a.Wildcard || a.Identifier.Type != "dns" || a.Identifier.Value != m.cfg.Host {
			return errors.New("unexpected ACME identifier")
		}
		if a.Status == "valid" {
			return nil
		}
		if a.Status != "pending" {
			return errors.New("ACME validation failed")
		}
		if m.challenge.Load() == nil {
			for _, ch := range a.Challenges {
				if ch.Type != "tls-alpn-01" {
					continue
				}
				cert, err := challengeCert(m.cfg.Host, ch.Token, c.jwk)
				if err != nil {
					return err
				}
				m.challenge.Store(cert)
				h, err = c.post(ctx, ch.URL, struct{}{}, nil)
				if err != nil {
					return err
				}
				break
			}
			if m.challenge.Load() == nil {
				return errors.New("CA did not offer tls-alpn-01")
			}
		}
		if err := wait(ctx, h); err != nil {
			return err
		}
	}
}
