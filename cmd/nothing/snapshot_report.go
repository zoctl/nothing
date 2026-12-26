package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

// Reports can go to monitoring systems. Include counts, never object names,
// voter addresses, credential paths or values from the checkpoint.
type recoveryReport struct {
	SourceIndex      uint64          `json:"sourceIndex"`
	RecoveredIndex   uint64          `json:"recoveredIndex"`
	SeedBootIndex    uint64          `json:"seedBootIndex,omitempty"`
	Voters           int             `json:"voters"`
	Objects          int             `json:"objects"`
	Keys             int             `json:"keys"`
	Leases           int             `json:"leases"`
	SeedWritten      bool            `json:"seedWritten"`
	ReplacementDrill bool            `json:"replacementDrill,omitempty"`
	SecretsTested    bool            `json:"secretsTested"`
	Actions          recoveryActions `json:"actions"`
	IsolatedSeconds  float64         `json:"isolatedSeconds"`
	Phases           struct {
		Prepare   float64 `json:"prepare"`
		Restore   float64 `json:"restore"`
		Election  float64 `json:"election"`
		Replicate float64 `json:"replicate"`
		Verify    float64 `json:"verify"`
		Seed      float64 `json:"seed"`
		SeedBoot  float64 `json:"seedBoot,omitempty"`
	} `json:"phaseSeconds"`
	LimitSeconds   float64       `json:"limitSeconds,omitempty"`
	OverBudget     bool          `json:"overBudget"`
	Excluded       []string      `json:"excluded"`
	Backup         *backupReport `json:"backup,omitempty"`
	ArchiveStarted *time.Time    `json:"archiveStarted,omitempty"`
}

type recoveryActions struct {
	SecretsResealed      int  `json:"secretsResealed"`
	ClusterCAOmitted     bool `json:"clusterCAOmitted,omitempty"`
	PoolsOmitted         int  `json:"poolsOmitted"`
	NodesReset           int  `json:"nodesReset"`
	InstancesStopped     int  `json:"instancesStopped"`
	MaintenanceCancelled int  `json:"maintenanceJobsCancelled"`
	RoutesReset          int  `json:"routesReset"`
}

type backupReport struct {
	Archive           string    `json:"archive"`
	Started           time.Time `json:"started"`
	TimeAuthenticated bool      `json:"timeAuthenticated"`
	GapSeconds        *float64  `json:"gapSeconds"`
	Kept              int       `json:"kept"`
	Pruned            int       `json:"pruned"`
}

func (r *recoveryReport) recordActions(batch *store.Batch) {
	for _, op := range batch.Ops {
		kind := op.Kind
		if op.Object != nil {
			kind = op.Object.Kind
		}
		switch kind {
		case spec.KindSecret:
			if op.Type == store.OpDelete {
				r.Actions.ClusterCAOmitted = true
			} else {
				r.Actions.SecretsResealed++
			}
		case spec.KindNode:
			r.Actions.NodesReset++
		case spec.KindInstance:
			r.Actions.InstancesStopped++
		case spec.KindJob:
			r.Actions.MaintenanceCancelled++
		case spec.KindPool:
			r.Actions.PoolsOmitted++
		case spec.KindRoute:
			r.Actions.RoutesReset++
		}
	}
	r.SecretsTested = r.Actions.SecretsResealed > 0
}

var recoveryExclusions = []string{"later writes", "volumes", "agent files", "external data", "TLS", "workload startup"}

func (r *recoveryReport) write(out io.Writer, format string, limit time.Duration) error {
	r.Excluded = recoveryExclusions
	r.LimitSeconds = limit.Seconds()
	r.OverBudget = limit > 0 && r.IsolatedSeconds > r.LimitSeconds
	var err error
	if format == "json" {
		// One line per successful run, including with backup -every.
		err = json.NewEncoder(out).Encode(r)
	} else {
		err = r.text(out)
	}
	if err != nil {
		return err
	}
	if r.OverBudget {
		return errors.New("isolated drill exceeds -max-duration")
	}
	return nil
}

func (r *recoveryReport) text(out io.Writer) error {
	if b := r.Backup; b != nil {
		gap := "first"
		if b.GapSeconds != nil {
			gap = time.Duration(*b.GapSeconds * float64(time.Second)).Round(time.Second).String()
		}
		if _, err := fmt.Fprintf(out, "saved %s; checkpoint start %s (%s); gap %s; kept %d; pruned %d\n",
			b.Archive, b.Started.Format(time.RFC3339), backupTimeSource(b.TimeAuthenticated), gap, b.Kept, b.Pruned); err != nil {
			return err
		}
	}
	result := "drill passed; no seed saved, Secret decryption not tested"
	if r.ReplacementDrill || r.SeedWritten {
		a := r.Actions
		result = "replacement drill passed; no seed saved"
		if r.OverBudget {
			result = "replacement drill verified but over budget; no seed saved"
		} else if r.SeedWritten {
			result = fmt.Sprintf("wrote replacement seed at index %d", r.RecoveredIndex)
		}
		result += fmt.Sprintf("; Secrets resealed: %d; Pools omitted: %d; Nodes reset: %d; "+
			"Instances stopped in copy: %d; maintenance Jobs cancelled: %d; Routes reset: %d",
			a.SecretsResealed, a.PoolsOmitted, a.NodesReset, a.InstancesStopped, a.MaintenanceCancelled, a.RoutesReset)
		if a.ClusterCAOmitted {
			result += "; cluster CA omitted"
			if !r.SecretsTested {
				result += "; no remaining Secrets to test resealing"
			}
		} else if !r.SecretsTested {
			result += "; no Secrets to verify the original token"
		}
		if r.SeedBootIndex != 0 {
			result += fmt.Sprintf("; temporary voters booted seed at index %d and replicated to %d in %.3fs", r.RecoveredIndex, r.SeedBootIndex, r.Phases.SeedBoot)
		}
		if r.SeedWritten {
			result += "\nKeep isolated. Starting agents can run workloads and retry Jobs."
		}
	} else if r.OverBudget {
		result = "drill verified but over budget; no seed saved, Secret decryption not tested"
	}
	_, err := fmt.Fprintf(out, "%s\nsource Raft index %d; voters: %d; objects: %d; keys: %d; leases: %d; isolated recovery %s\n"+
		"Excludes later writes, volumes, agent files and external data. No agents started.\n",
		result, r.SourceIndex, r.Voters, r.Objects, r.Keys, r.Leases,
		time.Duration(r.IsolatedSeconds*float64(time.Second)).Round(time.Millisecond))
	return err
}
