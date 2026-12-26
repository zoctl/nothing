package api

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/zoctl/nothing/internal/spec"
)

// A grant follows one object version, never a later rotation or replacement.
type SecretRevision struct {
	Name    string `json:"name"`
	Version uint64 `json:"version,string"`
}

func (p SecretRevision) Read() string { return fmt.Sprintf("rotation/%s/%d", p.Name, p.Version) }

func ParseRotationRead(read string) (SecretRevision, bool) {
	rest, ok := strings.CutPrefix(read, "rotation/")
	name, version, _ := strings.Cut(rest, "/")
	v, err := strconv.ParseUint(version, 10, 64)
	p := SecretRevision{Name: name, Version: v}
	return p, ok && spec.ValidName(name, 63) == nil && err == nil && v > 0 && p.Read() == read
}

// RotationResult deliberately omits consumer identities and launch versions.
type RotationResult struct {
	SecretRevision
	Current int `json:"current"`
	Earlier int `json:"earlier"`
	Unknown int `json:"unknown"`
	Files   int `json:"files"`
}
