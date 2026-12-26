package node

import (
	"maps"
	"testing"
)

func TestPressureInputs(t *testing.T) {
	if p, ok := psiPercent([]byte("some avg10=12.34 avg60=45.67 avg300=1.00 total=987654\nfull avg10=0.00\n")); !ok || p != 12.34 {
		t.Fatal(p, ok)
	}
	for _, data := range []string{"", "full avg10=0.00", "some avg60=0.00", "some avg10=NaN", "some avg10=+Inf", "some avg10=-1", "some avg10=100.01", "some avg10=bad"} {
		if _, ok := psiPercent([]byte(data)); ok {
			t.Errorf("accepted %q", data)
		}
	}
	for _, tc := range []struct {
		total, available uint64
		want             float64
		valid            bool
	}{
		{100, 10, 90, true}, {0, 0, 0, false}, {1, 2, 0, false}, {1 << 63, 1 << 61, 75, true}, {1000, 0, 100, true},
	} {
		if got, ok := diskPercent(tc.total, tc.available); got != tc.want || ok != tc.valid {
			t.Errorf("%+v: %v %t", tc, got, ok)
		}
	}
}

func TestPressureSampling(t *testing.T) {
	limits := map[string]int{"cpu": 80, "memory": 10, "disk": 90, "io": 20}
	values := map[string]float64{"cpu": 80, "memory": 9.99, "disk": 98}
	read := func(resource string) (float64, bool) { p, ok := values[resource]; return p, ok }
	if samplePressure(nil, nil) != nil {
		t.Fatal("pressure enabled by default")
	}
	states := samplePressure(limits, read)
	if !maps.Equal(states, map[string]string{"cpuPressure": "high", "memoryPressure": "clear", "diskPressure": "high", "ioPressure": "unknown"}) {
		t.Fatal(states)
	}
	delete(values, "memory")
	if samplePressure(limits, read)["memoryPressure"] != "unknown" || states["memoryPressure"] != "clear" {
		t.Fatal("reused sample")
	}
	a := &Agent{cfg: Config{DataDir: t.TempDir() + "/missing", Pressure: map[string]int{"disk": 90}}}
	if got := a.heartbeat().Status.Pressure; !maps.Equal(got, map[string]string{"diskPressure": "unknown"}) {
		t.Fatal(got)
	}
}

func TestStorageHeartbeat(t *testing.T) {
	a := &Agent{cfg: Config{Disk: 2048, IOPS: 150, RecoveryOnly: true}}
	if st := a.heartbeat().Status; st.Disk != 2048 || st.IOPS != 150 || !st.RecoveryOnly {
		t.Fatal(st.Disk, st.IOPS, st.RecoveryOnly)
	}
}
