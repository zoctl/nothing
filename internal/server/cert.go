package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/zoctl/nothing/internal/pki"
	"github.com/zoctl/nothing/internal/spec"
)

// CASecret is the Secret a cluster that signs its nodes' certificates
// keeps its CA in: the certificate under cert, the key under key.
const CASecret = "cluster-ca"

// certDays is how long a certificate signed here is good for, at most
// and when the request doesn't say.
const certDays = 825

// handleCertificate signs a node's request for a certificate with the
// cluster's CA: what a machine a pool makes asks at its first start, when
// nobody is there to sign for it. Whoever has the cluster token has the
// Secret too, so this gives away nothing the token doesn't. Any server
// answers, from its own copy of the Secret.
func (s *Server) handleCertificate(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Request string `json:"request"`
		Days    int    `json:"days"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 64<<10)).Decode(&req); err != nil || req.Request == "" {
		writeErr(w, http.StatusBadRequest, errors.New(`want {"request":"a certificate request in PEM"}`))
		return
	}
	if req.Days <= 0 || req.Days > certDays {
		req.Days = certDays
	}
	o := s.store.Get(spec.KindSecret, CASecret)
	if o == nil {
		writeErr(w, http.StatusNotFound, fmt.Errorf("this cluster signs no certificates: it has no Secret %s", CASecret))
		return
	}
	o, err := s.openSecret(o, true)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	var sp spec.SecretSpec
	if err := json.Unmarshal(o.Spec, &sp); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	cert, err := pki.Sign([]byte(sp.Data["cert"]), []byte(sp.Data["key"]), []byte(req.Request), req.Days)
	if err != nil {
		code := http.StatusBadRequest
		if strings.HasPrefix(err.Error(), "ca") {
			// The Secret's fault, not the request's.
			code, err = http.StatusInternalServerError, fmt.Errorf("Secret %s: %w", CASecret, err)
		}
		writeErr(w, code, err)
		return
	}
	if names, end, err := pki.Names(cert); err == nil {
		s.cfg.Logf("signed a certificate for %s, good until %s", strings.Join(names, ", "), end.Format("2 Jan 2006"))
	}
	writeJSON(w, 0, struct {
		Certificate string `json:"certificate"`
	}{string(cert)})
}
