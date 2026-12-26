package spec

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
)

// Maintenance is an explicit inventory, not just the nodes online at start.
// The first node is the canary. Checks run on the service's primary when set.
type Maintenance struct {
	Nodes             []string `json:"nodes"`
	Voters            int      `json:"voters"`
	PrimaryService    string   `json:"primaryService,omitempty"`
	Window            Duration `json:"window"`
	Recovery          Duration `json:"recovery"`
	DryRun            bool     `json:"dryRun,omitempty"`
	SupervisorVersion string   `json:"supervisorVersion,omitempty"`
}

type MaintenanceStatus struct {
	Until     time.Time `json:"until"`
	Completed []string  `json:"completed,omitempty"`
	Target    string    `json:"target,omitempty"`
	Stage     string    `json:"stage,omitempty"`
	Since     time.Time `json:"since,omitzero"`
	Instance  string    `json:"instance,omitempty"`
	BootID    string    `json:"bootID,omitempty"`
	CheckedBy string    `json:"checkedBy,omitempty"`
	Reboot    bool      `json:"reboot,omitempty"`
}

var versionLabel = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._+-]{0,127}$`)

func ValidVersionLabel(label string) bool {
	return label != "supervisor-only" && versionLabel.MatchString(label)
}

func (j *JobSpec) validateMaintenance() error {
	m := j.Maintenance
	if !j.Every || j.Parallel != 1 || j.RetryCount() != 0 || j.Deadline <= 0 {
		return errors.New("maintenance requires every, parallel: 1, retries: 0 and a deadline")
	}
	if j.Run.RuntimeOf() != RuntimeExec || len(j.Sidecars)+len(j.Ports) != 0 {
		return errors.New("maintenance needs a single exec without ports")
	}
	if len(m.Nodes) == 0 || m.Voters < 3 || m.Recovery <= 0 || m.Window <= m.Recovery || j.Deadline >= m.Window-m.Recovery {
		return errors.New("maintenance needs nodes, at least three voters, positive recovery and a window longer than deadline plus recovery")
	}
	if m.PrimaryService != "" {
		if err := ValidName(m.PrimaryService, maxName(KindService)); err != nil {
			return fmt.Errorf("maintenance primaryService: %w", err)
		}
	}
	seen := map[string]bool{}
	for _, n := range m.Nodes {
		if err := ValidName(n, 63); err != nil {
			return fmt.Errorf("maintenance: %w", err)
		}
		if seen[n] {
			return fmt.Errorf("maintenance: repeated node %q", n)
		}
		seen[n] = true
	}
	for _, env := range []StringMap{j.Env, j.Run.Env} {
		for k := range env {
			if strings.HasPrefix(k, "NOTHING_") {
				return fmt.Errorf("maintenance reserves %s", k)
			}
		}
	}
	return nil
}
