package cloud

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Tokens hands out OAuth access tokens.
type Tokens interface {
	Token(ctx context.Context) (string, error)
}

// ServiceAccount gets tokens for a Google service account's JSON key
// with a signed JWT, keeping each until shortly before it expires.
func ServiceAccount(hc *http.Client, key []byte) (Tokens, error) {
	var k struct {
		Type     string `json:"type"`
		Email    string `json:"client_email"`
		Key      string `json:"private_key"`
		TokenURI string `json:"token_uri"`
	}
	if err := json.Unmarshal(key, &k); err != nil {
		return nil, fmt.Errorf("key: %w", err)
	}
	if k.Type != "service_account" || k.Email == "" || k.Key == "" {
		return nil, errors.New("key: not a service account key")
	}
	block, _ := pem.Decode([]byte(k.Key))
	if block == nil {
		return nil, errors.New("key: private_key isn't PEM")
	}
	parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		if parsed, err = x509.ParsePKCS1PrivateKey(block.Bytes); err != nil {
			return nil, fmt.Errorf("key: %w", err)
		}
	}
	rk, ok := parsed.(*rsa.PrivateKey)
	if !ok {
		return nil, errors.New("key: not RSA")
	}
	if k.TokenURI == "" {
		k.TokenURI = "https://oauth2.googleapis.com/token"
	}
	return &saTokens{hc: hc, email: k.Email, key: rk, uri: k.TokenURI, now: time.Now}, nil
}

type saTokens struct {
	hc    *http.Client
	email string
	key   *rsa.PrivateKey
	uri   string
	now   func() time.Time

	mu      sync.Mutex
	token   string
	expires time.Time
}

const computeScope = "https://www.googleapis.com/auth/compute"

func (t *saTokens) Token(ctx context.Context) (string, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.now()
	if t.token != "" && now.Before(t.expires.Add(-time.Minute)) {
		return t.token, nil
	}
	enc := base64.RawURLEncoding
	header := enc.EncodeToString([]byte(`{"alg":"RS256","typ":"JWT"}`))
	claims, _ := json.Marshal(map[string]any{"iss": t.email, "scope": computeScope, "aud": t.uri,
		"iat": now.Unix(), "exp": now.Add(time.Hour).Unix()})
	unsigned := header + "." + enc.EncodeToString(claims)
	sum := sha256.Sum256([]byte(unsigned))
	sig, err := rsa.SignPKCS1v15(rand.Reader, t.key, crypto.SHA256, sum[:])
	if err != nil {
		return "", err
	}
	form := url.Values{"grant_type": {"urn:ietf:params:oauth:grant-type:jwt-bearer"}, "assertion": {unsigned + "." + enc.EncodeToString(sig)}}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.uri, strings.NewReader(form.Encode()))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := t.hc.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	var out struct {
		Token   string `json:"access_token"`
		Expires int    `json:"expires_in"`
		Error   string `json:"error_description"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&out); err != nil {
		return "", fmt.Errorf("gcp token: %s", resp.Status)
	}
	if resp.StatusCode != http.StatusOK || out.Token == "" {
		return "", fmt.Errorf("gcp token: %s %s", resp.Status, out.Error)
	}
	t.token, t.expires = out.Token, now.Add(time.Duration(out.Expires)*time.Second)
	return t.token, nil
}

// MIG is a zonal GCP managed instance group.
type MIG struct {
	HTTP                *http.Client
	Project, Zone, Name string
	Tokens              Tokens
	Endpoint            string // https://compute.googleapis.com when empty
}

func (g *MIG) call(ctx context.Context, method, path string, in, out any) error {
	endpoint := g.Endpoint
	if endpoint == "" {
		endpoint = "https://compute.googleapis.com"
	}
	u := endpoint + "/compute/v1/projects/" + url.PathEscape(g.Project) + "/zones/" + url.PathEscape(g.Zone) +
		"/instanceGroupManagers/" + url.PathEscape(g.Name) + path
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, u, body)
	if err != nil {
		return err
	}
	tok, err := g.Tokens.Token(ctx)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := g.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		var e struct {
			Error struct {
				Message string `json:"message"`
			} `json:"error"`
		}
		if json.Unmarshal(b, &e) == nil && e.Error.Message != "" {
			return fmt.Errorf("gcp %s: %s", g.Name, e.Error.Message)
		}
		return fmt.Errorf("gcp %s: %s", g.Name, resp.Status)
	}
	if out != nil {
		return json.Unmarshal(b, out)
	}
	return nil
}

func (g *MIG) Size(ctx context.Context) (int, error) {
	var out struct {
		TargetSize int `json:"targetSize"`
	}
	err := g.call(ctx, http.MethodGet, "", nil, &out)
	return out.TargetSize, err
}

func (g *MIG) Resize(ctx context.Context, n int) error {
	return g.call(ctx, http.MethodPost, "/resize?size="+strconv.Itoa(n), nil, nil)
}

// Remove deletes the instance, which lowers the group's target size.
func (g *MIG) Remove(ctx context.Context, instance string) error {
	return g.call(ctx, http.MethodPost, "/deleteInstances", map[string][]string{
		"instances": {"zones/" + g.Zone + "/instances/" + instance}}, nil)
}
