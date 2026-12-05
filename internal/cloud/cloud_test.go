package cloud

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

// AWS's Signature Version 4 test suite (get-vanilla and
// get-vanilla-query-order-key-case).
func TestSign(t *testing.T) {
	k := Keys{ID: "AKIDEXAMPLE", Secret: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY"}
	at := time.Date(2015, 8, 30, 12, 36, 0, 0, time.UTC)
	for path, want := range map[string]string{
		"/":                             "5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31",
		"/?Param2=value2&Param1=value1": "b97d918cfa904a5beff61c982a1b6f458b799221646efd99d3219ec94cdf2500",
	} {
		req := httptest.NewRequest(http.MethodGet, "https://example.amazonaws.com"+path, nil)
		req.Header = http.Header{}
		k.Sign(req, nil, "service", "us-east-1", at)
		got := req.Header.Get("Authorization")
		if !strings.HasSuffix(got, "Signature="+want) || !strings.Contains(got, "SignedHeaders=host;x-amz-date,") {
			t.Errorf("%s: %s", path, got)
		}
	}
}

// fake answers requests with h, as a cloud would.
type fake func(*http.Request) (int, string)

func (f fake) RoundTrip(req *http.Request) (*http.Response, error) {
	code, body := f(req)
	return &http.Response{StatusCode: code, Status: http.StatusText(code), Body: io.NopCloser(strings.NewReader(body)), Header: http.Header{}, Request: req}, nil
}

func TestASG(t *testing.T) {
	var calls []string
	hc := &http.Client{Transport: fake(func(req *http.Request) (int, string) {
		if !strings.HasPrefix(req.Header.Get("Authorization"), "AWS4-HMAC-SHA256 Credential=AKID/") || req.Header.Get("X-Amz-Security-Token") != "tok" {
			return 403, `<ErrorResponse><Error><Code>SignatureDoesNotMatch</Code></Error></ErrorResponse>`
		}
		b, _ := io.ReadAll(req.Body)
		q, _ := url.ParseQuery(string(b))
		calls = append(calls, req.URL.Host+" "+q.Get("Action")+" "+q.Get("DesiredCapacity")+q.Get("InstanceId")+q.Get("ShouldDecrementDesiredCapacity"))
		switch q.Get("Action") {
		case "DescribeAutoScalingGroups":
			return 200, `<DescribeAutoScalingGroupsResponse><DescribeAutoScalingGroupsResult><AutoScalingGroups><member>
<AutoScalingGroupName>workers</AutoScalingGroupName><DesiredCapacity>2</DesiredCapacity></member></AutoScalingGroups></DescribeAutoScalingGroupsResult></DescribeAutoScalingGroupsResponse>`
		case "TerminateInstanceInAutoScalingGroup":
			return 400, `<ErrorResponse><Error><Code>ValidationError</Code><Message>Instance Id not found</Message></Error></ErrorResponse>`
		}
		return 200, `<Response/>`
	})}
	p := &spec.PoolSpec{AWS: &spec.AWSGroup{Region: "us-east-1", Group: "workers", Secret: "aws"}}
	g, err := New(hc, p, map[string]string{"accessKeyId": "AKID", "secretAccessKey": "s", "sessionToken": "tok"})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if n, err := g.Size(ctx); n != 2 || err != nil {
		t.Fatalf("size %d, %v", n, err)
	}
	if err := g.Resize(ctx, 3); err != nil {
		t.Fatal(err)
	}
	if err := g.Remove(ctx, "i-0abc"); err == nil || !strings.Contains(err.Error(), "ValidationError: Instance Id not found") {
		t.Fatalf("remove: %v", err)
	}
	want := "autoscaling.us-east-1.amazonaws.com DescribeAutoScalingGroups |autoscaling.us-east-1.amazonaws.com SetDesiredCapacity 3|autoscaling.us-east-1.amazonaws.com TerminateInstanceInAutoScalingGroup i-0abctrue"
	if got := strings.Join(calls, "|"); got != want {
		t.Fatalf("calls:\n%s\nwant:\n%s", got, want)
	}
}

func TestMIG(t *testing.T) {
	rk, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	der, _ := x509.MarshalPKCS8PrivateKey(rk)
	key, _ := json.Marshal(map[string]string{"type": "service_account", "client_email": "scaler@example.iam.gserviceaccount.com",
		"private_key": string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})), "token_uri": "https://oauth2.example.com/token"})
	var calls []string
	tokens := 0
	hc := &http.Client{Transport: fake(func(req *http.Request) (int, string) {
		if req.URL.Host == "oauth2.example.com" {
			req.ParseForm()
			parts := strings.Split(req.PostForm.Get("assertion"), ".")
			sig, _ := base64.RawURLEncoding.DecodeString(parts[2])
			sum := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
			if rsa.VerifyPKCS1v15(&rk.PublicKey, crypto.SHA256, sum[:], sig) != nil {
				return 400, `{"error_description":"bad signature"}`
			}
			claims, _ := base64.RawURLEncoding.DecodeString(parts[1])
			if !strings.Contains(string(claims), `"iss":"scaler@example.iam.gserviceaccount.com"`) {
				return 400, `{"error_description":"bad claims"}`
			}
			tokens++
			return 200, `{"access_token":"ya29.x","expires_in":3600}`
		}
		if req.Header.Get("Authorization") != "Bearer ya29.x" {
			return 401, `{"error":{"message":"unauthenticated"}}`
		}
		var body []byte
		if req.Body != nil {
			body, _ = io.ReadAll(req.Body)
		}
		calls = append(calls, req.Method+" "+req.URL.RequestURI()+" "+string(body))
		return 200, `{"targetSize":1}`
	})}
	p := &spec.PoolSpec{GCP: &spec.GCPGroup{Project: "proj", Zone: "us-central1-a", Group: "workers", Secret: "gcp"}}
	g, err := New(hc, p, map[string]string{"key": string(key)})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if n, err := g.Size(ctx); n != 1 || err != nil {
		t.Fatalf("size %d, %v", n, err)
	}
	if err := g.Resize(ctx, 2); err != nil {
		t.Fatal(err)
	}
	if err := g.Remove(ctx, "workers-x1z2"); err != nil {
		t.Fatal(err)
	}
	const base = "/compute/v1/projects/proj/zones/us-central1-a/instanceGroupManagers/workers"
	want := "GET " + base + " |POST " + base + "/resize?size=2 |POST " + base + `/deleteInstances {"instances":["zones/us-central1-a/instances/workers-x1z2"]}`
	if got := strings.Join(calls, "|"); got != want {
		t.Fatalf("calls:\n%s\nwant:\n%s", got, want)
	}
	if tokens != 1 {
		t.Fatalf("%d tokens for three calls", tokens)
	}
}

func TestExternalAccount(t *testing.T) {
	const audience = "//iam.googleapis.com/projects/1/locations/global/workloadIdentityPools/p/providers/aws"
	cfg, _ := json.Marshal(map[string]any{
		"type": "external_account", "audience": audience,
		"subject_token_type":                "urn:ietf:params:aws:token-type:aws4_request",
		"token_url":                         "https://sts.example.com/v1/token",
		"service_account_impersonation_url": "https://iam.example.com/v1/projects/-/serviceAccounts/scaler@example.iam.gserviceaccount.com:generateAccessToken",
		"credential_source": map[string]string{"environment_id": "aws1",
			"regional_cred_verification_url": "https://sts.{region}.amazonaws.com?Action=GetCallerIdentity&Version=2011-06-15"},
	})
	var steps []string
	hc := &http.Client{Transport: fake(func(req *http.Request) (int, string) {
		switch req.URL.Host {
		case "sts.example.com":
			req.ParseForm()
			f := req.PostForm
			raw, err := url.QueryUnescape(f.Get("subject_token"))
			if err != nil {
				return 400, err.Error()
			}
			var sub struct {
				URL, Method string
				Headers     []struct{ Key, Value string }
			}
			json.Unmarshal([]byte(raw), &sub)
			h := map[string]string{}
			for _, kv := range sub.Headers {
				h[kv.Key] = kv.Value
			}
			if sub.URL != "https://sts.us-west-2.amazonaws.com?Action=GetCallerIdentity&Version=2011-06-15" || sub.Method != "POST" ||
				h["host"] != "sts.us-west-2.amazonaws.com" || h["x-goog-cloud-target-resource"] != audience ||
				!strings.HasPrefix(h["authorization"], "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/") ||
				!strings.Contains(h["authorization"], "/us-west-2/sts/aws4_request, SignedHeaders=host;x-amz-date;x-goog-cloud-target-resource, ") {
				return 400, "bad subject " + raw
			}
			if f.Get("audience") != audience || f.Get("grant_type") != "urn:ietf:params:oauth:grant-type:token-exchange" {
				return 400, "bad form"
			}
			steps = append(steps, "sts")
			return 200, `{"access_token":"federated","expires_in":3600}`
		case "iam.example.com":
			if req.Header.Get("Authorization") != "Bearer federated" {
				return 401, "no"
			}
			steps = append(steps, "impersonate")
			return 200, `{"accessToken":"ya29.sa","expireTime":"` + time.Now().Add(time.Hour).UTC().Format(time.RFC3339) + `"}`
		}
		if req.Header.Get("Authorization") != "Bearer ya29.sa" {
			return 401, `{"error":{"message":"unauthenticated"}}`
		}
		steps = append(steps, "compute")
		return 200, `{"targetSize":1}`
	})}
	p := &spec.PoolSpec{GCP: &spec.GCPGroup{Project: "proj", Zone: "us-west1-a", Group: "workers", Secret: "gcp"}}
	g, err := New(hc, p, map[string]string{"externalAccount": string(cfg), "accessKeyId": "AKIDEXAMPLE", "secretAccessKey": "secret", "awsRegion": "us-west-2"})
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if n, err := g.Size(context.Background()); n != 1 || err != nil {
			t.Fatalf("size %d, %v", n, err)
		}
	}
	if got := strings.Join(steps, ","); got != "sts,impersonate,compute,compute" {
		t.Fatalf("steps %s", got)
	}
	if _, err := New(hc, p, map[string]string{"externalAccount": string(cfg)}); err == nil {
		t.Fatal("no AWS keys, no error")
	}
}
