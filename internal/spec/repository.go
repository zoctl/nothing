package spec

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"
)

// A Repository's name is the gitset of its manifests.
type RepositorySpec struct {
	URL            string   `json:"url"`
	Branch         string   `json:"branch"`
	Path           string   `json:"path"`
	Interval       Duration `json:"interval"`
	Mode           string   `json:"mode"`
	ApprovedCommit string   `json:"approvedCommit,omitempty"`
	Prune          bool     `json:"prune,omitempty"`
}

// encoding/json matches field names case-insensitively and silently accepts
// null for scalar fields. Neither is safe for approval or prune settings.
func checkRepositoryFields(fields map[string]any, allowed ...string) error {
	for k, v := range fields {
		if !slices.Contains(allowed, k) {
			return fmt.Errorf("unknown field %q", k)
		}
		if v == nil {
			return fmt.Errorf("%s can't be null", k)
		}
	}
	return nil
}

func (s *RepositorySpec) UnmarshalJSON(data []byte) error {
	var fields map[string]any
	if err := json.Unmarshal(data, &fields); err != nil || fields == nil {
		return errors.New("Repository spec must be an object")
	}
	if err := checkRepositoryFields(fields, "url", "branch", "path", "interval", "mode", "approvedCommit", "prune"); err != nil {
		return err
	}
	if _, ok := fields["interval"].(string); !ok {
		return errors.New("interval must be a duration like 1m")
	}
	type plain RepositorySpec
	return json.Unmarshal(data, (*plain)(s))
}

func (s *RepositorySpec) validate() error {
	if GitRemoteProtocol(s.URL) == "" {
		return errors.New("url must be an HTTPS or SSH Git remote without credentials")
	}
	if !ValidGitBranch(s.Branch) {
		return errors.New("branch must be a Git branch name without refs/heads/")
	}
	s.Path = strings.TrimSuffix(s.Path, "/")
	if !ValidGitDir(s.Path) {
		return errors.New("path must be a relative Git manifest directory")
	}
	if d := s.Interval.D(); d < 10*time.Second || d > 24*time.Hour {
		return errors.New("interval must be between 10s and 24h")
	}
	switch s.Mode {
	case "sync":
		if !ValidGitID(s.ApprovedCommit) {
			return errors.New("sync requires a full Git ID in approvedCommit")
		}
	case "report", "approval":
		if s.ApprovedCommit != "" {
			return errors.New("approvedCommit requires sync mode")
		}
	default:
		return errors.New("mode must be report, approval or sync")
	}
	if s.Prune {
		return errors.New("prune is not supported")
	}
	return nil
}

var gitHost = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9.-]*$`)

// GitRemoteProtocol returns the protocol Git may use, or "" for an unsafe
// remote. Never include the input URL or a parse error in diagnostics.
func GitRemoteProtocol(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.String() != raw || !gitHost.MatchString(u.Hostname()) ||
		u.Host != u.Hostname() && u.Port() == "" || !ValidGitDir(strings.TrimPrefix(u.Path, "/")) || strings.ContainsAny(raw, "%?#") {
		return ""
	}
	if !(u.Scheme == "https" && u.User == nil || u.Scheme == "ssh" && (u.User == nil || u.User.String() == "git")) {
		return ""
	}
	return u.Scheme
}

var gitManifestDirPart = regexp.MustCompile(`^[a-zA-Z0-9_.][a-zA-Z0-9_.-]*$`)

// ValidGitDir accepts a relative Git directory without a trailing slash.
func ValidGitDir(dir string) bool {
	if dir == "" || len(dir) > 256 {
		return false
	}
	for part := range strings.SplitSeq(dir, "/") {
		if !gitManifestDirPart.MatchString(part) || part == "." || part == ".." || strings.EqualFold(part, ".git") {
			return false
		}
	}
	return true
}

// ValidGitBranch accepts a short branch name for fetching an exact ref.
func ValidGitBranch(name string) bool {
	return ValidGitDir(name) && ValidPushRef("refs/heads/"+name) && !strings.HasPrefix(name, "refs/") && name != "HEAD"
}

// ValidPushRef checks a full ref from a post-receive record, not just branches.
func ValidPushRef(ref string) bool {
	if !strings.HasPrefix(ref, "refs/") || strings.HasSuffix(ref, ".") ||
		strings.Contains(ref, "..") || strings.Contains(ref, "@{") || strings.ContainsAny(ref, " ~^:?*[\\") {
		return false
	}
	for _, c := range ref {
		if c < ' ' || c == 127 {
			return false
		}
	}
	for part := range strings.SplitSeq(ref, "/") {
		if part == "" || part[0] == '.' || strings.HasSuffix(part, ".lock") {
			return false
		}
	}
	return true
}
