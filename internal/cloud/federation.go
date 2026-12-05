package cloud

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// ExternalAccount gets Google tokens with AWS keys instead of a Google
// key, by workload identity federation: an external_account credential
// file whose credential_source is aws1. It signs a GetCallerIdentity
// with keys, trades that at Google's STS, and borrows the service
// account in service_account_impersonation_url when there is one.
func ExternalAccount(hc *http.Client, config []byte, keys Keys, region string) (Tokens, error) {
	var c struct {
		Type             string `json:"type"`
		Audience         string `json:"audience"`
		SubjectTokenType string `json:"subject_token_type"`
		TokenURL         string `json:"token_url"`
		Impersonate      string `json:"service_account_impersonation_url"`
		Source           struct {
			Environment string `json:"environment_id"`
			VerifyURL   string `json:"regional_cred_verification_url"`
		} `json:"credential_source"`
	}
	if err := json.Unmarshal(config, &c); err != nil {
		return nil, fmt.Errorf("external account: %w", err)
	}
	if c.Type != "external_account" || c.Audience == "" || c.TokenURL == "" {
		return nil, errors.New("external account: needs type external_account, audience and token_url")
	}
	if !strings.HasPrefix(c.Source.Environment, "aws") || c.Source.VerifyURL == "" {
		return nil, errors.New("external account: only an aws credential_source with regional_cred_verification_url")
	}
	if keys.ID == "" || keys.Secret == "" || region == "" {
		return nil, errors.New("external account: needs AWS keys and a region")
	}
	return &fedTokens{hc: hc, keys: keys, region: region, audience: c.Audience, subjectType: c.SubjectTokenType,
		tokenURL: c.TokenURL, impersonate: c.Impersonate,
		verify: strings.ReplaceAll(c.Source.VerifyURL, "{region}", region), now: time.Now}, nil
}

type fedTokens struct {
	hc                                    *http.Client
	keys                                  Keys
	region, audience, subjectType, verify string
	tokenURL, impersonate                 string
	now                                   func() time.Time

	mu      sync.Mutex
	token   string
	expires time.Time
}

const cloudScope = "https://www.googleapis.com/auth/cloud-platform"

func (t *fedTokens) Token(ctx context.Context) (string, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.now()
	if t.token != "" && now.Before(t.expires.Add(-time.Minute)) {
		return t.token, nil
	}
	subject, err := t.subject(now)
	if err != nil {
		return "", err
	}
	typ := t.subjectType
	if typ == "" {
		typ = "urn:ietf:params:aws:token-type:aws4_request"
	}
	form := url.Values{
		"grant_type":           {"urn:ietf:params:oauth:grant-type:token-exchange"},
		"audience":             {t.audience},
		"scope":                {cloudScope},
		"requested_token_type": {"urn:ietf:params:oauth:token-type:access_token"},
		"subject_token_type":   {typ},
		"subject_token":        {subject},
	}
	var sts struct {
		Token   string `json:"access_token"`
		Expires int    `json:"expires_in"`
	}
	if err := t.post(ctx, t.tokenURL, "application/x-www-form-urlencoded", "", []byte(form.Encode()), &sts); err != nil {
		return "", fmt.Errorf("gcp sts: %w", err)
	}
	if sts.Token == "" {
		return "", errors.New("gcp sts: no access_token")
	}
	if t.impersonate == "" {
		t.token, t.expires = sts.Token, now.Add(time.Duration(sts.Expires)*time.Second)
		return t.token, nil
	}
	body, _ := json.Marshal(map[string]any{"scope": []string{cloudScope}})
	var sa struct {
		Token   string    `json:"accessToken"`
		Expires time.Time `json:"expireTime"`
	}
	if err := t.post(ctx, t.impersonate, "application/json", sts.Token, body, &sa); err != nil {
		return "", fmt.Errorf("gcp impersonation: %w", err)
	}
	if sa.Token == "" {
		return "", errors.New("gcp impersonation: no accessToken")
	}
	t.token, t.expires = sa.Token, sa.Expires
	return t.token, nil
}

// subject is the signed GetCallerIdentity request Google's STS replays
// to AWS, URL-encoded JSON.
func (t *fedTokens) subject(now time.Time) (string, error) {
	req, err := http.NewRequest(http.MethodPost, t.verify, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("X-Goog-Cloud-Target-Resource", t.audience)
	t.keys.Sign(req, nil, "sts", t.region, now)
	type header struct {
		Key   string `json:"key"`
		Value string `json:"value"`
	}
	headers := []header{{"host", req.URL.Host}}
	for _, k := range []string{"Authorization", "X-Amz-Date", "X-Amz-Security-Token", "X-Goog-Cloud-Target-Resource"} {
		if v := req.Header.Get(k); v != "" {
			headers = append(headers, header{strings.ToLower(k), v})
		}
	}
	b, err := json.Marshal(map[string]any{"url": t.verify, "method": http.MethodPost, "headers": headers})
	if err != nil {
		return "", err
	}
	return url.QueryEscape(string(b)), nil
}

func (t *fedTokens) post(ctx context.Context, u, ctype, bearer string, body []byte, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", ctype)
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	resp, err := t.hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s: %s", resp.Status, strings.TrimSpace(string(b)))
	}
	return json.Unmarshal(b, out)
}
