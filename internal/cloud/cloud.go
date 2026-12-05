// Package cloud resizes groups of machines in a cloud: AWS Auto Scaling
// groups and GCP managed instance groups, over their REST APIs with the
// standard library alone.
package cloud

import (
	"context"
	"fmt"
	"net/http"

	"github.com/zoctl/nothing/internal/spec"
)

// Group is a group of machines the cloud keeps at a target size.
type Group interface {
	// Size is the group's target size.
	Size(ctx context.Context) (int, error)
	// Resize sets it.
	Resize(ctx context.Context, n int) error
	// Remove ends one machine and lowers the target by one, so it isn't
	// replaced.
	Remove(ctx context.Context, instance string) error
}

// New makes the Group for a pool, with the keys from its Secret.
func New(hc *http.Client, p *spec.PoolSpec, secret map[string]string) (Group, error) {
	if hc == nil {
		hc = http.DefaultClient
	}
	switch {
	case p.AWS != nil:
		c := Keys{ID: secret["accessKeyId"], Secret: secret["secretAccessKey"], Token: secret["sessionToken"]}
		if c.ID == "" || c.Secret == "" {
			return nil, fmt.Errorf("secret %s: needs accessKeyId and secretAccessKey", p.AWS.Secret)
		}
		return &ASG{HTTP: hc, Region: p.AWS.Region, Name: p.AWS.Group, Keys: c}, nil
	case p.GCP != nil:
		var ts Tokens
		var err error
		switch {
		case secret["key"] != "":
			ts, err = ServiceAccount(hc, []byte(secret["key"]))
		case secret["externalAccount"] != "":
			keys := Keys{ID: secret["accessKeyId"], Secret: secret["secretAccessKey"], Token: secret["sessionToken"]}
			ts, err = ExternalAccount(hc, []byte(secret["externalAccount"]), keys, secret["awsRegion"])
		default:
			return nil, fmt.Errorf("secret %s: needs key, a service account's JSON key, or externalAccount with accessKeyId, secretAccessKey and awsRegion", p.GCP.Secret)
		}
		if err != nil {
			return nil, fmt.Errorf("secret %s: %w", p.GCP.Secret, err)
		}
		return &MIG{HTTP: hc, Project: p.GCP.Project, Zone: p.GCP.Zone, Name: p.GCP.Group, Tokens: ts}, nil
	}
	return nil, fmt.Errorf("no cloud")
}
