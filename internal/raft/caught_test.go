package raft

import (
	"fmt"
	"slices"
	"testing"
	"time"
)

func TestHealthyVoters(t *testing.T) {
	n := &Node{role: Leader, caught: true, commit: 42, peers: []string{"a", "b", "c"}, match: map[string]uint64{"b": 42, "c": 41}, lastAck: map[string]time.Time{"b": time.Now(), "c": time.Now()}}
	n.cfg.ID = "a"
	if n.HealthyVoters(time.Minute) != 0 {
		t.Fatal("lagging voter")
	}
	n.match["c"] = 42
	if n.HealthyVoters(time.Minute) != 3 {
		t.Fatal("ready")
	}
	n.lastAck["b"] = time.Now().Add(-time.Hour)
	if n.HealthyVoters(time.Minute) != 0 {
		t.Fatal("silent voter")
	}
}

// caughtUp waits for id to say it has caught up and returns what its state
// machine held when it did.
func (c *cluster) caughtUp(id string) []string {
	c.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !c.node(id).CaughtUp() {
		if time.Now().After(deadline) {
			c.t.Fatalf("%s never caught up: %+v", id, c.node(id).Status())
		}
		time.Sleep(time.Millisecond)
	}
	return c.fsms[id].list()
}

// A server starts with its state machine at its last snapshot and its log
// unapplied, since only a leader can tell it how much of it is committed.
// It was read from all the same: an agent that started with its server
// was shown the cluster as of that snapshot. CaughtUp is false until
// everything committed before the start is applied.
func TestCaughtUpAfterRestart(t *testing.T) {
	for _, every := range []uint64{0, 8} {
		t.Run(fmt.Sprint("snapshot every ", every), func(t *testing.T) {
			c := newCluster(t, 3, every)
			l := c.leader()
			var want []string
			for i := range 20 {
				c.apply(l, fmt.Sprint("a", i))
				want = append(want, fmt.Sprint("a", i))
			}
			var f string
			for _, id := range c.ids {
				c.waitItems(id, want)
				c.caughtUp(id)
				if id != l {
					f = id
				}
			}

			// One server restarts and reaches nobody: it has no way to
			// know what's committed, and says so for as long.
			c.stop(f)
			for i := range 5 {
				c.apply(l, fmt.Sprint("b", i))
				want = append(want, fmt.Sprint("b", i))
			}
			c.cut(f, true)
			c.start(f)
			time.Sleep(4 * c.election)
			if c.node(f).CaughtUp() {
				t.Fatalf("%s says it caught up with nobody to hear from, holding %v", f, short(c.fsms[f].list()))
			}
			if got := c.fsms[f].list(); len(got) >= 20 {
				t.Fatalf("%s applied %d entries before a leader said they were committed", f, len(got))
			}
			if c.node(f).Status().CaughtUp {
				t.Fatal("Status says caught up")
			}
			c.cut(f, false)
			if got := c.caughtUp(f); !slices.Equal(got, want) {
				t.Fatalf("%s caught up holding %v, want %v", f, short(got), short(want))
			}

			// Every server at once, as after a power cut: the one that
			// wins knows no more than the others until its first entry
			// commits.
			for _, id := range c.ids {
				c.stop(id)
			}
			for _, id := range c.ids {
				c.start(id)
				if c.node(id).CaughtUp() {
					t.Fatalf("%s says it caught up as it starts", id)
				}
			}
			for _, id := range c.ids {
				if got := c.caughtUp(id); !slices.Equal(got, want) {
					t.Fatalf("%s caught up holding %v, want %v", id, short(got), short(want))
				}
			}
			c.apply(c.leader(), "end")
		})
	}
}

// One server alone leads itself, and has caught up when its own first
// entry is applied.
func TestCaughtUpAlone(t *testing.T) {
	c := newCluster(t, 1, 0)
	c.apply(c.leader(), "a")
	c.stop("n1")
	c.start("n1")
	if got := c.caughtUp("n1"); !slices.Equal(got, []string{"a"}) {
		t.Fatalf("caught up holding %v", got)
	}
}
