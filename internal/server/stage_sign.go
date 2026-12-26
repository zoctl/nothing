package server

import (
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// StageSigner is optional. Only a public key belongs on the servers.
type StageSigner struct {
	PublicKey string `json:"publicKey"`
}

func (s *StageSigner) key() ed25519.PublicKey {
	der, err := base64.StdEncoding.DecodeString(s.PublicKey)
	if err != nil || base64.StdEncoding.EncodeToString(der) != s.PublicKey {
		return nil
	}
	k, err := x509.ParsePKIXPublicKey(der)
	if err != nil {
		return nil
	}
	pub, _ := k.(ed25519.PublicKey)
	return pub
}

func (s *StageSigner) Validate(token string, secureServer bool) error {
	if s != nil && (!secureServer || !clusterKey(token) || s.key() == nil) {
		return errors.New("stageSigner requires a TLS server without plain fallback, a cluster token and an Ed25519 publicKey (base64 PKIX DER)")
	}
	return nil
}

func stageSignature(text string) []byte {
	b, err := base64.StdEncoding.DecodeString(text)
	if err != nil || len(b) != ed25519.SignatureSize || base64.StdEncoding.EncodeToString(b) != text {
		return nil
	}
	return b
}

// A deployment grant covers the entire approved request, not just the package.
// Hash the typed JSON so clients need not preserve whitespace or field order.
func (p StageRequest) Deployment() string {
	if p.Signature == "" || p.Approval == "" || !p.Valid() {
		return ""
	}
	data, _ := json.Marshal(p)
	return fmt.Sprintf("%x", sha256.Sum256(data))
}

func deploymentPath(digest string) string {
	if !hex256(digest) {
		return ""
	}
	return StagePath + "/" + digest
}

func StageToken(token, name, digest string, ttl time.Duration) (string, error) {
	path := deploymentPath(digest)
	if path == "" {
		return "", errors.New("expected a signed stage plan's deployment digest")
	}
	return mintPromoter(token, name, path, ttl)
}

// Statement binds one package to one build and destination. The same
// signature covers both phases; the two leader approvals remain distinct.
// Validated names cannot contain spaces, commas or line breaks. Sign explicit
// options, even if they select the defaults, in a fixed order.
func (p StagePlan) Statement() []byte {
	version := 1
	if p.Workflow != "" || p.Jobs != nil || p.Migration != "" {
		version = 2
	}
	b := fmt.Appendf(nil, "nothing stage v%d\nrun %s\nuid %d\nworkflowGeneration %d\ncommit %s\nsha256 %s\nhost %s\nroute %s\n", version, p.Run, p.RunUID, p.WorkflowGeneration, p.Commit, p.SHA256, p.Host, p.Route)
	if p.Workflow != "" {
		b = fmt.Appendf(b, "workflow %s\n", p.Workflow)
	}
	if p.Jobs != nil {
		b = fmt.Appendf(b, "jobs %s\n", strings.Join(p.Jobs, ","))
	}
	if p.Migration != "" {
		b = fmt.Appendf(b, "migration %s\n", p.Migration)
	}
	return b
}

func (s *StageSigner) verify(p StagePlan) error {
	if s == nil {
		if p.Signature != "" {
			return errors.New("stageSigner not configured")
		}
		return nil
	}
	return s.VerifySignature(p)
}

// VerifySignature always requires a signed statement, even when used offline.
// The caller supplies validated statement fields and the actual package digest.
func (s StageSigner) VerifySignature(p StagePlan) error {
	key := s.key()
	if _, _, ok := p.buildSelection(); !ok || key == nil || !ed25519.Verify(key, p.Statement(), stageSignature(p.Signature)) {
		return errors.New("need a valid signature for this build and destination")
	}
	return nil
}
