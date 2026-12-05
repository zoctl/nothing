package raft

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"testing"
	"time"
)

// Servers are cut off, stopped (which drops whatever their disk didn't have
// yet) and given slow or stuck disks at random while one client writes, now
// and then to a leader that's cut off and doesn't know it yet. Every write
// that was acknowledged is there at the end, once and in order, a write
// that wasn't is there once or not at all, and every server ends up with
// the same list.
func TestChaos(t *testing.T) {
	seeds, rounds := 4, 150
	if testing.Short() {
		seeds = 1
	}
	// RAFT_CHAOS=seeds,rounds for a longer run.
	if v := os.Getenv("RAFT_CHAOS"); v != "" {
		if _, err := fmt.Sscanf(v, "%d,%d", &seeds, &rounds); err != nil {
			t.Fatalf("RAFT_CHAOS=%q: %v", v, err)
		}
	}
	for seed := range seeds {
		t.Run(fmt.Sprint("seed=", seed+1), func(t *testing.T) {
			t.Parallel()
			chaos(t, uint64(seed+1), rounds)
		})
	}
}

func chaos(t *testing.T, seed uint64, rounds int) {
	rng := rand.New(rand.NewPCG(seed, 99))
	c := newCluster(t, 3+2*int(seed%2), 7)
	stopped, cut := map[string]bool{}, map[string]bool{}
	stuck, unstick := "", func() {}
	c.leader()
	var acked []string
	sent := 0
	write := func(wait time.Duration) {
		var l *Node
		for until := time.Now().Add(500 * time.Millisecond); l == nil; time.Sleep(5 * time.Millisecond) {
			for _, id := range c.ids {
				if n := c.node(id); n != nil && n.IsLeader() {
					if cut[id] { // its log gets an entry the others never see
						ctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
						sent++
						n.Apply(ctx, []byte(fmt.Sprint("v", sent)))
						cancel()
						continue
					}
					l = n
				}
			}
			if l == nil && time.Now().After(until) {
				return
			}
		}
		sent++
		v := fmt.Sprint("v", sent)
		ctx, cancel := context.WithTimeout(context.Background(), wait)
		defer cancel()
		if _, err := l.Apply(ctx, []byte(v)); err == nil {
			acked = append(acked, v)
		}
	}
	// leading is a leader the others can hear, if there is one.
	leading := func() string {
		for _, id := range c.ids {
			if n := c.node(id); n != nil && n.IsLeader() && !cut[id] {
				return id
			}
		}
		return ""
	}
	// out is a server taken out of the configuration, to be put back.
	out := ""
	back := func(wait time.Duration) {
		l := leading()
		if out == "" || l == "" {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), wait)
		defer cancel()
		if err := c.node(l).AddVoter(ctx, out); err == nil || slices.Contains(c.node(l).Peers(), out) {
			out = ""
		}
	}
	for range rounds {
		id := c.ids[rng.IntN(len(c.ids))]
		switch k := rng.IntN(34); {
		case k >= 32:
			// A leader stopping hands its place over, with whatever else
			// is going on.
			if l := leading(); l != "" && l != stuck { // a stuck disk holds the node with it once its term has to change
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
				c.node(l).Handoff(ctx)
				cancel()
			}
		case k >= 30:
			// A server leaves the configuration and comes back, as one
			// replaced does. With one out, a quorum is of the rest.
			if out != "" {
				back(100 * time.Millisecond)
				break
			}
			l := leading()
			if l == "" || len(stopped)+len(cut) > 0 || stuck != "" || id == l {
				break
			}
			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			if err := c.node(l).RemoveVoter(ctx, id); err == nil || !slices.Contains(c.node(l).Peers(), id) {
				out = id
			}
			cancel()
		case k < 2 && out == "" && len(stopped)+len(cut) < len(c.ids)/2 && !stopped[id] && !cut[id]:
			if id == stuck {
				stuck = ""
			}
			c.stop(id)
			stopped[id] = true
		case k < 5 && stopped[id]:
			c.start(id)
			delete(stopped, id)
		case k < 7 && out == "" && len(stopped)+len(cut) < len(c.ids)/2 && !stopped[id] && !cut[id]:
			c.cut(id, true)
			cut[id] = true
		case k < 10 && cut[id]:
			c.cut(id, false)
			delete(cut, id)
		case k < 13 && !stopped[id] && id != stuck:
			c.slow(id, time.Duration(rng.IntN(25))*time.Millisecond) // well under the election timeout
		case k == 13 && !stopped[id] && id != stuck:
			c.node(id).store.delay.Store(nil)
		case k < 16 && stuck == "" && !stopped[id]:
			stuck, unstick = id, c.block(id)
		case k < 18 && stuck != "":
			unstick()
			if n := c.node(stuck); n != nil {
				n.store.delay.Store(nil)
			}
			stuck = ""
		case k < 20:
			// The worst moment: the leader goes dark just as whoever was
			// cut off comes back, and a server with a stuck disk loses
			// power. What was acknowledged has to be with the others.
			var l string
			for _, id := range c.ids {
				if n := c.node(id); n != nil && n.IsLeader() && !cut[id] {
					l = id
				}
			}
			if l == "" || len(stopped) > 0 || out != "" {
				break
			}
			// A leader whose own disk is stuck loses power instead, and
			// another server is the one cut off.
			dark := l
			if stuck == l {
				dark = c.others(l)[rng.IntN(len(c.ids)-1)]
			}
			c.net.mu.Lock()
			for _, id := range c.ids {
				c.net.down[id] = id == dark
			}
			c.net.mu.Unlock()
			clear(cut)
			cut[dark] = true
			if stuck != "" {
				c.stop(stuck)
				c.start(stuck)
				stuck = ""
			}
		default:
			write(200 * time.Millisecond)
		}
		// What two servers have applied never disagrees.
		var longest []string
		for _, id := range c.ids {
			got := c.fsms[id].list()
			short, long := got, longest
			if len(short) > len(long) {
				short, long = long, short
			}
			if !slices.Equal(short, long[:len(short)]) {
				t.Fatalf("seed %d: %s applied %v, another server %v", seed, id, got, longest)
			}
			longest = long
		}
	}
	unstick()
	for id := range stopped {
		c.start(id)
	}
	for _, id := range c.ids {
		c.cut(id, false)
		c.node(id).store.delay.Store(nil)
	}
	// A server that led while it was cut off may still say it does.
	deadline := time.Now().Add(10 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		l := c.node(c.leader())
		var err error
		for _, id := range c.ids { // whoever was taken out comes back
			if err == nil && !slices.Contains(l.Peers(), id) {
				err = l.AddVoter(ctx, id)
			}
		}
		if err == nil {
			_, err = l.Apply(ctx, []byte("end"))
		}
		cancel()
		if err == nil && len(l.Peers()) == len(c.ids) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("seed %d: no write goes through with every server back: %v", seed, err)
		}
	}
	var final []string
	for {
		final = c.fsms[c.ids[0]].list()
		same := slices.Contains(final, "end")
		for _, id := range c.ids[1:] {
			same = same && slices.Equal(c.fsms[id].list(), final)
		}
		if same {
			break
		}
		if time.Now().After(deadline) {
			for _, id := range c.ids {
				t.Logf("%s: %+v, %d applied", id, c.node(id).Status(), len(c.fsms[id].list()))
			}
			t.Fatalf("seed %d: the servers never agreed", seed)
		}
		time.Sleep(10 * time.Millisecond)
	}
	seen := map[string]int{}
	for _, v := range final {
		seen[v]++
		if seen[v] > 1 && v != "end" {
			t.Fatalf("seed %d: %s was applied twice", seed, v)
		}
	}
	at := 0
	for _, v := range acked {
		i := slices.Index(final[at:], v)
		if i < 0 {
			t.Fatalf("seed %d: acknowledged write %s is gone, or out of order (%d acknowledged of %d)", seed, v, len(acked), sent)
		}
		at += i + 1
	}
	if len(acked) < rounds/8 {
		t.Errorf("seed %d: only %d of %d writes went through", seed, len(acked), sent)
	}
	t.Logf("seed %d: %d of %d writes acknowledged, %d applied", seed, len(acked), sent, len(seen)-1)
}
