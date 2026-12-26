package server

import (
	"errors"
	"net/netip"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

// WorkerNetwork reserves a private subnet and a name prefix, not individual
// machines. The placement remains known even after removing the last key.
type WorkerNetwork struct {
	CIDR     netip.Prefix `json:"cidr"`
	Port     uint16       `json:"port"`
	Template Worker       `json:"template"`
}

const enrollmentPrefix = "enrolled-"

func (n *WorkerNetwork) Reserved(name string) bool {
	return n != nil && strings.HasPrefix(name, enrollmentPrefix)
}

func (n *WorkerNetwork) conflicts(addr string) bool {
	if n == nil {
		return false
	}
	ap, err := netip.ParseAddrPort(addr)
	// A DNS name could move into the reserved range after admission.
	return err != nil || n.CIDR.Contains(ap.Addr().Unmap())
}

func (n *WorkerNetwork) Validate(id string, peers []string, placements Workers, file string) error {
	if n == nil {
		return placements.Validate(id, peers, file)
	}
	if len(placements) != 0 || file == "" || !n.CIDR.IsValid() || n.CIDR != n.CIDR.Masked() ||
		!n.CIDR.Addr().Is4() || !n.CIDR.Addr().IsPrivate() || n.CIDR.Bits() < 16 || n.Port == 0 ||
		n.Template.Address != "" || n.Template.IP != "" || n.Template.TokenSHA256 != "" {
		return errors.New("workerNetwork needs a dedicated private IPv4 /16 or narrower, port, placement template and workerKeysFile instead of workersFile")
	}
	if n.conflicts(id) {
		return errors.New("workerNetwork needs a private subnet separate from server IPs")
	}
	for _, peer := range peers {
		if n.conflicts(peer) {
			return errors.New("workerNetwork requires literal server IPs outside its subnet")
		}
	}
	sample := n.at(n.CIDR.Addr())
	if err := (Workers{"template": sample}).validatePlacements(id, peers, true); err != nil {
		return err
	}
	keys := workerKeyCache{network: n}
	if keys.load(file, nil) == nil {
		return errWorkerKeys
	}
	return nil
}

func (n *WorkerNetwork) at(ip netip.Addr) Worker {
	w := n.Template
	w.Address = netip.AddrPortFrom(ip, n.Port).String()
	w.IP = ip.String()
	return w
}

// Renewing expiry keeps the identity. A replacement can't inherit the old
// assignments just because a provisioning system recycled the address.
func enrollmentName(ip, digest, pin string) string {
	return enrollmentPrefix + strings.ReplaceAll(ip, ".", "-") + "-" + tokenHash("enrollment/" + ip + "/" + digest + "/" + pin)[:32]
}

func EnrollmentCredential(raw string, ttl time.Duration, pin string) (string, string, error) {
	ip, err := netip.ParseAddr(raw)
	if err != nil || !ip.Is4() || !ip.IsPrivate() {
		return "", "", errors.New("enrollment needs a private IPv4 address")
	}
	token, line, err := WorkerCredential("worker", ttl, pin)
	if err != nil {
		return "", "", err
	}
	return token, enrollmentName(raw, tokenHash(token), pin) + strings.TrimPrefix(line, "worker"), nil
}

func (n *WorkerNetwork) placement(name string) (Worker, bool) {
	rest, _ := strings.CutPrefix(name, enrollmentPrefix)
	split := strings.LastIndexByte(rest, '-')
	if split < 0 {
		return Worker{}, false
	}
	ip, err := netip.ParseAddr(strings.ReplaceAll(rest[:split], "-", "."))
	if err != nil || !n.CIDR.Contains(ip) {
		return Worker{}, false
	}
	return n.at(ip), true
}

func (s *Server) placement(name string) (Worker, bool) {
	if n := s.cfg.WorkerNetwork; n.Reserved(name) {
		// Even an invalid reserved name must not fall through to ordinary auth.
		w, _ := n.placement(name)
		return w, true
	}
	w, ok := s.cfg.Workers[name]
	return w, ok
}

// A Node can disappear before the last Instance that refers to it.
func (s *Server) hasAssignments(name string) bool {
	for _, o := range s.list(spec.KindInstance) {
		in, err := spec.Decode[spec.InstanceSpec, spec.InstanceStatus](o)
		if err != nil || in.Spec.Node == name {
			return true
		}
	}
	return false
}
