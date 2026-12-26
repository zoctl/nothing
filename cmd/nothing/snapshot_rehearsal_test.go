package main

import (
	"fmt"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

type recoveryRehearsal struct {
	writes     []rehearsalWrite
	cut        int
	quorumLoss time.Time
}

type rehearsalWrite struct {
	name string
	ack  time.Time
}

// Count only independent client writes, not Raft entries from controllers,
// agent heartbeats or the backup barrier.
func (r *recoveryRehearsal) write(c *recoveryCluster, name string) {
	c.t.Helper()
	c.apply(fmt.Sprintf("kind: Config\nname: %s\nspec: {data: {marker: %s}}\n", name, name))
	w := rehearsalWrite{name: name, ack: time.Now()}
	if !w.present(c) {
		c.t.Fatalf("acknowledged marker %s missing on source", name)
	}
	r.writes = append(r.writes, w)
}

func (w rehearsalWrite) present(c *recoveryCluster) bool {
	c.t.Helper()
	o := c.leader().Store().Get(spec.KindConfig, w.name)
	if o == nil {
		return false
	}
	cfg, err := spec.Decode[spec.ConfigSpec, struct{}](o)
	if err != nil || cfg.Spec.Data["marker"] != w.name {
		c.t.Fatalf("incorrect marker %s", w.name)
	}
	return true
}

func (r *recoveryRehearsal) report(c *recoveryCluster, start, usable time.Time) {
	c.t.Helper()
	var lastRestored time.Time
	restored := 0
	for i, w := range r.writes {
		present := w.present(c)
		if present != (i < r.cut) {
			c.t.Fatalf("marker %s: restored=%t, before backup=%t", w.name, present, i < r.cut)
		}
		if present {
			restored++
			lastRestored = w.ack
		}
	}
	lost := len(r.writes) - restored
	if restored == 0 || lost == 0 {
		c.t.Fatal("expected acknowledged writes on both sides of the backup")
	}
	lastAck := r.writes[len(r.writes)-1].ack
	c.t.Logf("synthetic recovery: restore_to_usable=%s quorum_loss_to_usable=%s acknowledged=%d restored=%d lost=%d ack_gap=%s point_age_at_loss=%s",
		usable.Sub(start), usable.Sub(r.quorumLoss), len(r.writes), restored, lost,
		lastAck.Sub(lastRestored), r.quorumLoss.Sub(lastRestored))
}
