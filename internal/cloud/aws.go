package cloud

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Keys are AWS access keys; Token is set for temporary ones.
type Keys struct {
	ID, Secret, Token string
}

// Sign adds Signature Version 4 headers to req for service in region,
// signing every header it has. body is the request's payload.
func (k Keys) Sign(req *http.Request, body []byte, service, region string, now time.Time) {
	now = now.UTC()
	stamp, day := now.Format("20060102T150405Z"), now.Format("20060102")
	sum := sha256.Sum256(body)
	payload := hex.EncodeToString(sum[:])
	req.Header.Set("X-Amz-Date", stamp)
	if k.Token != "" {
		req.Header.Set("X-Amz-Security-Token", k.Token)
	}

	headers := map[string]string{"host": req.Host}
	if headers["host"] == "" {
		headers["host"] = req.URL.Host
	}
	for name, vals := range req.Header {
		headers[strings.ToLower(name)] = strings.Join(vals, ",")
	}
	names := make([]string, 0, len(headers))
	for name := range headers {
		names = append(names, name)
	}
	sort.Strings(names)
	var canonHeaders strings.Builder
	for _, name := range names {
		canonHeaders.WriteString(name + ":" + strings.TrimSpace(headers[name]) + "\n")
	}
	signed := strings.Join(names, ";")

	path := req.URL.EscapedPath()
	if path == "" {
		path = "/"
	}
	q := req.URL.Query()
	keys := make([]string, 0, len(q))
	for key := range q {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	var query []string
	for _, key := range keys {
		vals := q[key]
		sort.Strings(vals)
		for _, v := range vals {
			query = append(query, awsEscape(key)+"="+awsEscape(v))
		}
	}
	canon := strings.Join([]string{req.Method, path, strings.Join(query, "&"), canonHeaders.String(), signed, payload}, "\n")
	scope := day + "/" + region + "/" + service + "/aws4_request"
	h := sha256.Sum256([]byte(canon))
	toSign := "AWS4-HMAC-SHA256\n" + stamp + "\n" + scope + "\n" + hex.EncodeToString(h[:])

	key := mac([]byte("AWS4"+k.Secret), day)
	for _, part := range []string{region, service, "aws4_request"} {
		key = mac(key, part)
	}
	sig := hex.EncodeToString(mac(key, toSign))
	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential="+k.ID+"/"+scope+", SignedHeaders="+signed+", Signature="+sig)
}

func mac(key []byte, data string) []byte {
	m := hmac.New(sha256.New, key)
	m.Write([]byte(data))
	return m.Sum(nil)
}

// awsEscape is RFC 3986 escaping, as SigV4 wants it.
func awsEscape(s string) string {
	return strings.ReplaceAll(url.QueryEscape(s), "+", "%20")
}

// ASG is an AWS Auto Scaling group.
type ASG struct {
	HTTP     *http.Client
	Region   string
	Name     string
	Keys     Keys
	Endpoint string // https://autoscaling.<region>.amazonaws.com when empty
	Now      func() time.Time
}

func (g *ASG) call(ctx context.Context, action string, params url.Values, out any) error {
	params.Set("Action", action)
	params.Set("Version", "2011-01-01")
	body := []byte(params.Encode())
	endpoint := g.Endpoint
	if endpoint == "" {
		endpoint = "https://autoscaling." + g.Region + ".amazonaws.com/"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(string(body)))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded; charset=utf-8")
	now := time.Now
	if g.Now != nil {
		now = g.Now
	}
	g.Keys.Sign(req, body, "autoscaling", g.Region, now())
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
				Code    string `xml:"Code"`
				Message string `xml:"Message"`
			} `xml:"Error"`
		}
		if xml.Unmarshal(b, &e) == nil && e.Error.Code != "" {
			return fmt.Errorf("aws %s: %s: %s", action, e.Error.Code, e.Error.Message)
		}
		return fmt.Errorf("aws %s: %s", action, resp.Status)
	}
	if out != nil {
		return xml.Unmarshal(b, out)
	}
	return nil
}

func (g *ASG) Size(ctx context.Context) (int, error) {
	var out struct {
		Groups []struct {
			Name    string `xml:"AutoScalingGroupName"`
			Desired int    `xml:"DesiredCapacity"`
		} `xml:"DescribeAutoScalingGroupsResult>AutoScalingGroups>member"`
	}
	if err := g.call(ctx, "DescribeAutoScalingGroups", url.Values{"AutoScalingGroupNames.member.1": {g.Name}}, &out); err != nil {
		return 0, err
	}
	for _, grp := range out.Groups {
		if grp.Name == g.Name {
			return grp.Desired, nil
		}
	}
	return 0, fmt.Errorf("aws: no auto scaling group %s in %s", g.Name, g.Region)
}

func (g *ASG) Resize(ctx context.Context, n int) error {
	return g.call(ctx, "SetDesiredCapacity", url.Values{"AutoScalingGroupName": {g.Name},
		"DesiredCapacity": {strconv.Itoa(n)}, "HonorCooldown": {"false"}}, nil)
}

func (g *ASG) Remove(ctx context.Context, instance string) error {
	return g.call(ctx, "TerminateInstanceInAutoScalingGroup", url.Values{"InstanceId": {instance},
		"ShouldDecrementDesiredCapacity": {"true"}}, nil)
}
