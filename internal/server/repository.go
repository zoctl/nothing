package server

import (
	"encoding/json"
	"fmt"

	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

// Recheck even an unpinned write: a Repository may have taken over the set
// since planning, including for older clients that don't send a commit.
func (s *Server) checkRepository(set string, match *Match, commit string, dry bool) error {
	cur := s.store.Get(spec.KindRepository, set)
	if match == nil {
		if cur != nil && !dry {
			return fmt.Errorf("%w: Repository/%s requires a repository match", store.ErrConflict, set)
		}
		return nil
	}
	if cur == nil || cur.UID != match.UID || cur.Version != match.Version {
		return fmt.Errorf("%w: Repository/%s changed since read", store.ErrConflict, set)
	}
	if dry {
		return nil
	}
	var policy spec.RepositorySpec
	if err := json.Unmarshal(cur.Spec, &policy); err != nil {
		return fmt.Errorf("%w: invalid Repository/%s spec", store.ErrConflict, set)
	}
	switch policy.Mode {
	case "approval":
		// A repository match already requires an explicit full commit.
		return nil
	case "sync":
		if commit != policy.ApprovedCommit {
			return fmt.Errorf("%w: commit not approved for Repository/%s", store.ErrConflict, set)
		}
		return nil
	default:
		return fmt.Errorf("%w: Repository/%s mode %q does not allow writes", store.ErrConflict, set, policy.Mode)
	}
}
