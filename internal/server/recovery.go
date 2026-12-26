package server

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

// RecoveryOmissions apply only to the replacement copy.
type RecoveryOmissions struct {
	Pools, ClusterCA bool
}

// RecoveryBatch is only for an isolated copy. Authenticate every Secret
// before proposing any changes. Neither plaintext nor tokens enter Raft.
func RecoveryBatch(st *store.Store, oldToken, newToken string, omit RecoveryOmissions) (*store.Batch, error) {
	if !clusterKey(oldToken) || !hex256(newToken) || oldToken == newToken || strings.Trim(newToken, newToken[:1]) == "" {
		return nil, errors.New("recovery requires distinct cluster tokens")
	}
	old, next := Server{seal: newSealer(oldToken)}, Server{seal: newSealer(newToken)}
	b := &store.Batch{Time: time.Now().UTC(), Atomic: true}
	// Continue an existing audit trail across the replacement membership.
	if st.Audit() != nil {
		b.Audit = "recovery"
	}
	// A newly elected leader could act on a pending machine removal
	// before any agent checks in. Never replay cloud requests.
	pools, _ := st.List(spec.KindPool, nil)
	if len(pools) != 0 && !omit.Pools {
		return nil, errors.New("snapshot contains Pools: use -omit-pools and reapply reviewed Pools separately")
	}
	for _, o := range pools {
		b.Ops = append(b.Ops, store.Delete(o.Kind, o.Name).IfVersion(o.Version))
	}
	if err := resetRecoveryStatus(st, b); err != nil {
		return nil, err
	}
	secrets, _ := st.List(spec.KindSecret, nil)
	for _, o := range secrets {
		clear, err := old.openSecret(o, true)
		if err != nil || len(o.History) != 0 {
			return nil, errors.New("cannot open all Secrets with the original token")
		}
		// Authenticate even the signer we drop: it may be the only Secret
		// that can tell us whether the original token is correct.
		if omit.ClusterCA && o.Name == CASecret {
			b.Ops = append(b.Ops, store.Delete(o.Kind, o.Name).IfVersion(o.Version))
			continue
		}
		want := clear.Spec
		if err := next.sealSecret(clear); err != nil {
			return nil, errors.New("cannot reseal Secrets")
		}
		check, err := next.openSecret(clear, true)
		if err != nil || !bytes.Equal(want, check.Spec) {
			return nil, errors.New("cannot verify resealed Secrets")
		}
		b.Ops = append(b.Ops, store.Put(clear).IfVersion(o.Version))
	}
	return b, nil
}

// The replacement machines haven't sent a heartbeat. Don't advertise old
// addresses, hand old assignments to a new agent or resume a host reboot.
// Keep the specs (including stable node bindings) and completed job output.
func resetRecoveryStatus(st *store.Store, b *store.Batch) error {
	const reason = "cluster recovered from snapshot"
	for _, kind := range []string{spec.KindNode, spec.KindInstance, spec.KindJob, spec.KindRoute, spec.KindService} {
		objects, _ := st.List(kind, nil)
		for _, o := range objects {
			var status any
			switch kind {
			case spec.KindService:
				// Pending replacements belong to the old inventory. Preserve
				// other status, including fields from a newer server.
				var fields map[string]json.RawMessage
				if len(o.Status) != 0 && json.Unmarshal(o.Status, &fields) != nil {
					return errors.New("invalid Service status in checkpoint")
				}
				if _, ok := fields["recovering"]; !ok {
					continue
				}
				delete(fields, "recovering")
				status = fields
			case spec.KindRoute:
				if len(o.Status) == 0 {
					continue
				}
				status = spec.RouteStatus{}
			case spec.KindNode:
				status = spec.NodeStatus{Since: b.Time, Message: reason}
			case spec.KindInstance:
				in, err := spec.Decode[spec.InstanceSpec, spec.InstanceStatus](o)
				if err != nil {
					return errors.New("invalid Instance in checkpoint")
				}
				if in.Status.Terminal() && in.Status.Phase != spec.PhaseLost {
					continue
				}
				status = spec.InstanceStatus{Phase: spec.PhaseStopped, Finished: b.Time, Message: reason}
			case spec.KindJob:
				j, err := spec.Decode[spec.JobSpec, spec.JobStatus](o)
				if err != nil {
					return errors.New("invalid Job in checkpoint")
				}
				if j.Spec.Maintenance == nil || (j.Status.Done() && j.Status.Generation == j.Generation) {
					continue
				}
				status = spec.JobStatus{Phase: spec.JobCancelled, Generation: j.Generation, Finished: b.Time, Message: reason}
			}
			data, err := json.Marshal(status)
			if err != nil {
				return errors.New("invalid recovery status")
			}
			b.Ops = append(b.Ops, store.Status(kind, o.Name, data).IfVersion(o.Version))
		}
	}
	return nil
}
