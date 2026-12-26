package api

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/zoctl/nothing/internal/spec"
)

// A Route keeps its UID and generation across the status writes that move
// traffic. Neither a replacement nor a new plan should satisfy a CI check.
type CanaryRevision struct {
	Name       string `json:"name"`
	UID        uint64 `json:"uid"`
	Generation uint64 `json:"generation"`
}

func (r CanaryRevision) Read() string {
	return fmt.Sprintf("canary/%s/%d/%d", r.Name, r.UID, r.Generation)
}

// The grant, access check and HTTP request use the same literal spelling.
func ParseCanaryRead(read string) (CanaryRevision, error) {
	bad := errors.New("expected canary/NAME/UID/GENERATION with positive decimal pins")
	parts := strings.SplitN(read, "/", 5)
	if len(parts) != 4 || parts[0] != "canary" || spec.ValidName(parts[1], 63) != nil {
		return CanaryRevision{}, bad
	}
	uid, uerr := strconv.ParseUint(parts[2], 10, 64)
	gen, gerr := strconv.ParseUint(parts[3], 10, 64)
	r := CanaryRevision{Name: parts[1], UID: uid, Generation: gen}
	if uerr != nil || gerr != nil || uid == 0 || gen == 0 || r.Read() != read {
		return CanaryRevision{}, bad
	}
	return r, nil
}

// CanaryResult is the complete observer response, never a Route object.
type CanaryResult struct {
	CanaryRevision
	Phase     string `json:"phase"`
	Weight    int    `json:"weight"`
	Confirmed bool   `json:"confirmed"`
}
