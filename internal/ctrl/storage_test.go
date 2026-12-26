package ctrl

import (
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

func TestStorageReservations(t *testing.T) {
	s := newSim(t, "a", "b", "c")
	v, _ := Load(s.st)
	for _, name := range []string{"a", "b"} {
		n := v.Nodes[name]
		n.Status.Disk, n.Status.IOPS = 1024, 100
		s.write(store.Put(n.Object()))
	}
	s.apply(`kind: Service
name: web
spec:
  replicas: 3
  resources: {disk: 600, iops: 75}
  run: {exec: web}
---
kind: Job
name: build
spec:
  resources: {disk: 424, iops: 25}
  run: {exec: build}
`)
	s.tick(time.Second)
	v, _ = Load(s.st)
	v.Now = s.now
	if got := nodesOf(s.instances("Service/web")); got != "a,b" && got != "b,a" {
		t.Fatalf("placed on %q", got)
	}
	rows := v.Capacity()
	if rows[0].ReservedDisk != 1024 || rows[0].ReservedIOPS != 100 || rows[1].ReservedDisk != 600 || rows[1].ReservedIOPS != 75 || rows[2].ReservedDisk != 0 {
		t.Fatalf("capacity %+v", rows)
	}
	for _, tc := range []struct {
		r         spec.Resources
		why, hint string
	}{
		{spec.Resources{Disk: 425}, "not enough disk", "short by 1 MiB"},
		{spec.Resources{IOPS: 26}, "not enough iops", "short by 1 IOPS"},
	} {
		fits := v.ExplainPlacement("Job/other", &spec.Template{Resources: &tc.r}, false)
		if fits[1].Rejected != tc.why || !strings.Contains(fits[1].Hint, tc.hint) || fits[2].Rejected != tc.why {
			t.Fatalf("fits: %+v", fits)
		}
	}
	if lost := SimulateLoss(v, []string{"a"}); len(lost) != 1 || lost[0].Unplaced != 1 || !strings.Contains(lost[0].Reason, "not enough disk") {
		t.Fatalf("loss %+v", lost)
	}
	in := s.instances("Job/build")[0]
	in.Spec.Desired = spec.DesiredStop
	v.Instances[in.Name] = in
	if row := v.Capacity()[0]; row.ReservedDisk != 1024 || row.ReservedIOPS != 100 {
		t.Fatal("freed a stopping instance's claim")
	}
	in.Status.Phase = spec.PhaseSucceeded
	if row := v.Capacity()[0]; row.ReservedDisk != 600 || row.ReservedIOPS != 75 {
		t.Fatal("terminal instance kept its claim")
	}
}

func TestStorageStrategy(t *testing.T) {
	s := newSim(t, "a", "b")
	v, _ := Load(s.st)
	v.Nodes["a"].Status.Disk, v.Nodes["a"].Status.IOPS = 1024, 400
	v.Nodes["b"].Status.Disk, v.Nodes["b"].Status.IOPS = 2048, 200
	for _, tc := range []struct {
		r                spec.Resources
		balanced, packed string
	}{
		{spec.Resources{Disk: 512}, "b", "a"},
		{spec.Resources{IOPS: 50}, "a", "b"},
		{spec.Resources{Disk: 512, IOPS: 150}, "a", "b"},
	} {
		for strategy, want := range map[string]string{"balanced": tc.balanced, "binpack": tc.packed} {
			tmpl := &spec.Template{Resources: &tc.r, Placement: spec.Placement{Strategy: strategy}}
			if got, _, why := v.place("Job/test", tmpl); got != want {
				t.Fatalf("%s %+v: %q (%s), want %s", strategy, tc.r, got, why, want)
			}
		}
	}
}

func TestStoragePoolPacking(t *testing.T) {
	for offer, want := range map[string]int{"disk: 100": 0, "disk: 100, iops: 39": 0, "disk: 100, iops: 80": 3, "disk: 40, iops: 400": 5, "disk: 200, iops: 200": 1} {
		s := newSim(t)
		s.apply(`kind: Pool
name: cloud
spec:
  labels: {pool: cloud}
  max: 6
  node: {` + offer + `}
  aws: {region: us-east-1, group: workers, secret: aws}
---
kind: Service
name: web
spec:
  replicas: 5
  resources: {disk: 40, iops: 40}
  run: {exec: web}
`)
		v, _ := Load(s.st)
		v.Now, v.LeaderSince = s.now, s.now.Add(-time.Second)
		Run(v)
		if got := v.Pools["cloud"].Status.Desired; got != want {
			t.Errorf("%s: want %d machines, got %d", offer, want, got)
		}
	}
}

func TestStorageElection(t *testing.T) {
	s := newSim(t, "a")
	s.apply(`kind: Pool
name: cloud
spec:
  labels: {pool: cloud}
  max: 3
  node: {disk: 2147483647}
  aws: {region: us-east-1, group: workers, secret: aws}
---
kind: Job
name: build
spec:
  resources: {disk: 2147483647}
  run: {exec: build}
`)
	plan := func(beat time.Time) *View {
		v, _ := Load(s.st)
		v.Nodes["a"].Status.Disk = 2147483647
		v.Now, v.LeaderSince = s.now, s.now.Add(-time.Second)
		v.Seen = map[string]time.Time{"a": beat}
		Run(v)
		return v
	}
	if v := plan(s.now.Add(-time.Second)); len(v.Instances) != 0 || v.Pools["cloud"].Status.Desired != 0 || v.Jobs["build"].Status.Message != waitingForPlacement {
		t.Fatal("placed or requested growth before a fresh heartbeat")
	}
	v := plan(s.now)
	if len(v.Instances) != 1 || v.PlacementNodes["a"] == 0 {
		t.Fatal("did not pin the offer after a heartbeat")
	}
	if why := v.fits(v.Nodes["a"], &v.Jobs["build"].Spec.Template); why != "not enough disk" {
		t.Fatalf("overflow: %q", why)
	}
}

func TestStorageValidation(t *testing.T) {
	for _, fields := range []string{"disk: -1", "iops: -1", "disk: 2147483648", "iops: 0.5"} {
		for _, doc := range []string{
			`{kind: Job, name: j, spec: {run: {exec: build}, resources: {` + fields + `}}}`,
			`{kind: Pool, name: p, spec: {labels: {pool: cloud}, max: 1, aws: {region: x, group: y, secret: z}, node: {` + fields + `}}}`,
		} {
			if _, err := spec.ParseYAML([]byte(doc)); err == nil {
				t.Errorf("accepted %s", doc)
			}
		}
	}
	for _, mode := range []string{"stable: true", "offline: true"} {
		if _, err := spec.ParseYAML([]byte(`{kind: Service, name: s, spec: {run: {exec: web}, resources: {disk: 1}, ` + mode + `}}`)); err == nil || !strings.Contains(err.Error(), "disk") {
			t.Errorf("%s: %v", mode, err)
		}
	}
}
