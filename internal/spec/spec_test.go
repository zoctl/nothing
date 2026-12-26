package spec

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestAutoscalePolicy(t *testing.T) {
	const svc = "kind: Service\nname: web\nspec:\n  run: {exec: web}\n  replicas: 2\n  resources: {cpu: 100}\n  autoscale: "
	const base = "{min: 1, max: 4, "
	for _, p := range []string{"cpu: 65", "metrics: [{name: queue, perReplica: 40}]", "schedules: [{min: 4, cron: '@daily'}], mode: apply, scaleDownWindow: 5m"} {
		if _, err := ParseYAML([]byte(svc + base + p + "}")); err != nil {
			t.Fatal(err)
		}
	}
	for _, p := range []string{"cpu: 101", "cpu: 65, mode: auto", "cpu: 65, Mode: apply", "cpu: 65, scaleDownDelay: null", "cpu: 65, maxGrowth: -1", "cpu: 65, metricsFile: /tmp/file", "metrics: [{name: queue, perReplica: 2, threshold: 1}]", "metrics: [{name: q, threshold: 2},{name: q, threshold: 3}]", "schedules: [{min: 5, cron: '@daily'}]", "schedules: [{min: 3, cron: bad}]", "mode: apply"} {
		if _, err := ParseYAML([]byte(svc + base + p + "}")); err == nil {
			t.Error(p)
		}
	}
	for _, suffix := range []string{"\n  stable: true", "\n  minAvailable: 2", "\nlabels: {gitset: prod}"} {
		if _, err := ParseYAML([]byte(svc + base + "cpu: 65}" + suffix)); err == nil {
			t.Error(suffix)
		}
	}
}

func TestPoolGrowthPolicy(t *testing.T) {
	const pool = "kind: Pool\nname: cloud\nspec:\n  labels: {pool: cloud}\n  aws: {region: us-east-1, group: workers, secret: aws}\n  min: 2\n  max: 7\n  "
	for _, bad := range []string{
		"maxGrowth: -1", "maxGrowth: null", "hourlyBudget: null", "hourlyBudget: {}",
		"hourlyBudget: {machineMilliUSD: 1}", "hourlyBudget: {limitMilliUSD: 7}",
		"hourlyBudget: {machineMilliUSD: 0, limitMilliUSD: 1}",
		"hourlyBudget: {machineMilliUSD: 3, limitMilliUSD: 5}",
		"hourlyBudget: {machineMilliUSD: 1, limitMilliUSD: 2147483648}",
	} {
		if _, err := ParseYAML([]byte(pool + bad)); err == nil {
			t.Errorf("accepted %s", bad)
		}
	}
	for policy, want := range map[string]int{"": 7, "hourlyBudget: {machineMilliUSD: 1, limitMilliUSD: 100}": 7, "maxGrowth: 1\n  hourlyBudget: {machineMilliUSD: 3, limitMilliUSD: 8}": 2} {
		objs, err := ParseYAML([]byte(pool + policy))
		if err != nil {
			t.Fatal(err)
		}
		p, err := Decode[PoolSpec, PoolStatus](objs[0])
		if err != nil || p.Spec.GrowthLimit() != want {
			t.Fatalf("%s: %v, want %d", objs[0].Spec, err, want)
		}
	}
}

func TestHostWorkValidation(t *testing.T) {
	for _, bad := range []string{"Job, parallel: 1", "Job, every: true, parallel: -1", "Job, every: true, offline: true", "Service, offline: true", "Service, offline: true, every: true, env: {X: '${secret.x.y}'}", "Service, offline: true, stable: true"} {
		kind, fields, _ := strings.Cut(bad, ", ")
		if _, err := ParseYAML([]byte("kind: " + kind + "\nname: test\nspec: {run: {exec: local}, " + fields + "}")); err == nil {
			t.Errorf("accepted %s", bad)
		}
	}
}

func TestServiceDrain(t *testing.T) {
	for _, tc := range []struct {
		kind, fields string
		want         time.Duration
	}{
		{"Service", "stop: {drain: 1s, timeout: 3s}", time.Second},
		{"Service", "stop: {drain: 5m}", 5 * time.Minute},
		{"Service", "stop: {drain: 0s}", 0},
		{"Service", "stop: {drain: -1s}", -1},
		{"Service", "stop: {drain: 999ms}", -1},
		{"Service", "stop: {drain: 301s}", -1},
		{"Service", "stop: {drain: 2s}, partition: {stopAfter: 5s}", -1},
		{"Service", "stop: {drain: 2s}, every: true, offline: true", -1},
		{"Job", "stop: {drain: 2s}", -1},
	} {
		objs, err := ParseYAML([]byte("kind: " + tc.kind + "\nname: test\nspec: {run: {exec: local}, " + tc.fields + "}"))
		if tc.want < 0 {
			if err == nil || !strings.Contains(err.Error(), "stop.drain") {
				t.Errorf("%s %s: want stop.drain error, got %v", tc.kind, tc.fields, err)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		s, err := Decode[ServiceSpec, ServiceStatus](objs[0])
		if err != nil || s.Spec.Stop == nil || s.Spec.Stop.Drain.D() != tc.want {
			t.Fatalf("drain not preserved: %s", objs[0].Spec)
		}
	}
}

func TestServiceDrainedProbe(t *testing.T) {
	const prefix = "kind: Service\nname: test\nspec: {run: {exec: local}, ports: [http, admin], stop: {"
	const probe = "drained: {http: /drained, port: admin}"
	for _, bad := range []string{
		probe, "drain: 0s, " + probe,
		"drain: 30s, drained: {http: /drained}",
		"drain: 30s, drained: {http: /drained, port: other}",
		"drain: 30s, drained: {port: admin}",
		"drain: 30s, drained: {tcp: true, port: admin}",
		"drain: 30s, drained: {http: 'http://other/', port: admin}",
		"drain: 30s, drained: {http: //other, port: admin}",
		"drain: 30s, drained: {http: /a/../b, port: admin}",
		"drain: 30s, drained: {http: '/drained?token=x', port: admin}",
	} {
		if _, err := ParseYAML([]byte(prefix + bad + "}}")); err == nil {
			t.Errorf("accepted %s", bad)
		}
	}
	objs, err := ParseYAML([]byte(prefix + "drain: 30s, " + probe + "}}"))
	if err != nil {
		t.Fatal(err)
	}
	s, err := Decode[ServiceSpec, ServiceStatus](objs[0])
	if err != nil || s.Spec.Stop == nil || s.Spec.Stop.Drained == nil || *s.Spec.Stop.Drained != (DrainProbe{HTTP: "/drained", Port: "admin"}) {
		t.Fatalf("drain probe not preserved: %s", objs[0].Spec)
	}
}

func TestServicePartition(t *testing.T) {
	for _, tc := range []struct {
		kind, fields string
		valid        bool
	}{
		{"Service", "partition: {stopAfter: 20s}", true},
		{"Service", "partition: {}", false},
		{"Service", "partition: {stopAfter: 0s}", false},
		{"Service", "partition: {stopAfter: -5s}", false},
		{"Service", "partition: {stopAfter: 999ms}", false},
		{"Service", "every: true, offline: true, partition: {stopAfter: 20s}", false},
		{"Job", "partition: {stopAfter: 20s}", false},
	} {
		objs, err := ParseYAML([]byte("kind: " + tc.kind + "\nname: test\nspec: {run: {exec: local}, " + tc.fields + "}"))
		if (err == nil) != tc.valid {
			t.Errorf("%s %s: %v", tc.kind, tc.fields, err)
		} else if tc.valid {
			s, err := Decode[ServiceSpec, ServiceStatus](objs[0])
			if err != nil || s.Spec.Partition == nil || s.Spec.Partition.StopAfter.D() != 20*time.Second {
				t.Fatalf("partition not preserved: %s", objs[0].Spec)
			}
		}
	}
}

const web = `
kind: Service
name: web
labels: {app: web}
spec:
  replicas: 2
  minAvailable: 2
  run:
    exec: local/web -listen :${port.http} -name "a b"
    fetch: [{url: "https://example.com/web", sha256: abc}]
  ports: [http, "metrics:9100", {name: admin, port: 7000, to: 70}]
  env:
    PORT: 8080
    DEBUG: true
    DB: ${secret.web.database_url}
  ready: {http: /healthz}
  alive: {tcp: true, port: admin}
  rollout: {surge: 0, unavailable: 1}
---
kind: route
name: web
spec: {host: Web.Example.com., service: web}
---
kind: Schedule
name: backup
spec:
  cron: "30 2 * * *"
  zone: America/Los_Angeles
  job:
    run: {image: registry.example.com/backup:1}
`

func TestParseYAML(t *testing.T) {
	objs, err := ParseYAML([]byte(web))
	if err != nil {
		t.Fatal(err)
	}
	if len(objs) != 3 {
		t.Fatalf("%d objects", len(objs))
	}
	svc, err := Decode[ServiceSpec, ServiceStatus](objs[0])
	if err != nil {
		t.Fatal(err)
	}
	s := svc.Spec
	if s.ReplicaCount() != 2 || s.MinAvailable != 2 || s.Env["PORT"] != "8080" || s.Env["DEBUG"] != "true" || svc.Labels["app"] != "web" {
		t.Errorf("spec %+v", s)
	}
	if len(s.Ports) != 3 || s.Ports[1].Port != 9100 || s.Ports[2].To != 70 {
		t.Errorf("ports %+v", s.Ports)
	}
	if s.Ready.Port != "http" || s.Ready.Every.D().Seconds() != 10 || s.Ready.Failures != 3 {
		t.Errorf("ready defaults %+v", s.Ready)
	}
	if surge, un, _ := s.RolloutPolicy(); surge != 0 || un != 1 {
		t.Errorf("rollout %d %d", surge, un)
	}
	if s.Run.RuntimeOf() != RuntimeExec {
		t.Errorf("runtime %s", s.Run.RuntimeOf())
	}
	rt, _ := Decode[RouteSpec, struct{}](objs[1])
	if rt.Kind != KindRoute || rt.Spec.Host != "web.example.com" || rt.Spec.Path != "/" {
		t.Errorf("route %+v", rt)
	}
	sc, _ := Decode[ScheduleSpec, ScheduleStatus](objs[2])
	if sc.Spec.Concurrency != "forbid" || sc.Spec.Job.RetryCount() != 2 || sc.Spec.Job.Run.RuntimeOf() != RuntimeImage {
		t.Errorf("schedule %+v", sc.Spec)
	}
	refs := s.Template.Refs()
	if strings.Join(refs, ",") != "port.http,secret.web.database_url" && strings.Join(refs, ",") != "secret.web.database_url,port.http" {
		t.Errorf("refs %v", refs)
	}
}

func TestParseErrors(t *testing.T) {
	cases := map[string]string{
		"kind: Service\nname: web\nspec: {replcas: 2, run: {exec: x}}":                              `unknown field "replcas"`,
		"kind: Instance\nname: x\nspec: {}":                                                         "written by the cluster",
		"kind: Run\nname: x\nspec: {}":                                                              "written by the cluster",
		"kind: Service\nname: Web\nspec: {run: {exec: x}}":                                          "lower-case",
		"kind: Service\nname: web\nspec: {run: {}}":                                                 "set exec",
		"kind: Service\nname: web\nspec: {run: {exec: x}, ready: {http: /}}":                        "no ports",
		"kind: Service\nname: web\nspec: {run: {exec: x}, every: true, replicas: 2}":                "every runs one",
		"kind: Service\nname: web\nspec: {run: {exec: x}, minAvailable: -1}":                        "minAvailable",
		"kind: Service\nname: web\nspec: {run: {exec: x}, minAvailable: 2}":                         "minAvailable",
		"kind: Service\nname: web\nspec: {run: {exec: x}, replicas: 0, minAvailable: 1}":            "minAvailable",
		"kind: Service\nname: web\nspec: {run: {exec: x}, every: true, minAvailable: 1}":            "minAvailable",
		"kind: Service\nname: web\nspec: {run: {exec: x}, rollout: {surge: 0}}":                     "both be 0",
		"kind: Schedule\nname: b\nspec: {cron: '* *', job: {run: {exec: x}}}":                       "cron",
		"kind: Service\nname: web\nspec: {run: {exec: x}, files: [{path: /etc/x}]}":                 "relative",
		"kind: Service\nname: web\nspec: {run: {exec: 'a \"b'}}":                                    "unfinished quote",
		"kind: Job\nname: j\nspec: {run: {exec: x}, ports: [http], alive: {tcp: true}}":             "jobs restart",
		"kind: Route\nname: r\nspec: {host: 'a b', service: web}":                                   "host",
		"kind: Service\nname: web\nspec: {run: {exec: x, runtime: docker}}":                         "runtime",
		"kind: Service\nname: web\nspec: {run: {image: x, runtime: exec}}":                          "container runtime",
		"kind: Service\nname: web\nspec: {run: {exec: x}, stable: true, rollout: {surge: 1}}":       "in place",
		"kind: Service\nname: web\nspec: {run: {exec: x, fetch: [{url: 'https://a/b', as: ../x}]}}": "plain file name",

		"kind: Service\nname: db\nspec: {run: {exec: db}, stable: true, placement: {failureDomain: rack}}": "placement.failureDomain conflicts with stable",
	}
	for doc, want := range cases {
		_, err := ParseYAML([]byte(doc))
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q: %v, want %q", doc, err, want)
		}
	}
}

func TestExpand(t *testing.T) {
	vals := map[string]string{"port.http": "8080", "secret.a.b": "s3"}
	got, err := Expand("x=${port.http} y=${ secret.a.b } z=$${port.http}", func(r string) (string, bool) {
		v, ok := vals[r]
		return v, ok
	})
	if err != nil || got != "x=8080 y=s3 z=${port.http}" {
		t.Errorf("%q %v", got, err)
	}
	if _, err := Expand("${nope}", func(string) (string, bool) { return "", false }); err == nil {
		t.Error("unknown ref expanded")
	}
	if k, n, key, ok := SourceOf("config.app.log.level"); !ok || k != KindConfig || n != "app" || key != "log.level" {
		t.Errorf("SourceOf %s %s %s", k, n, key)
	}
}

func TestSplitCommand(t *testing.T) {
	got, err := SplitCommand(`a  'b c' "d \"e\"" f\ g`)
	if err != nil || strings.Join(got, "|") != `a|b c|d "e"|f g` {
		t.Errorf("%q %v", got, err)
	}
}

func TestSelector(t *testing.T) {
	sel, _ := ParseSelector("a=b, c, !d")
	if !sel.Matches(map[string]string{"a": "b", "c": "x"}) || sel.Matches(map[string]string{"a": "b", "c": "", "d": "1"}) || sel.Matches(map[string]string{"a": "b"}) {
		t.Error("selector")
	}
	if sel.String() != "!d,a=b,c" {
		t.Error(sel.String())
	}
}

func TestKnownKind(t *testing.T) {
	for in, want := range map[string]string{"svc": KindService, "services": KindService, "Instance": KindInstance, "routes": KindRoute} {
		if k, ok := KnownKind(in); !ok || k != want {
			t.Errorf("%s: %s", in, k)
		}
	}
}

// Values that would leave a probe stuck, two runs on one port or a typo
// turned into SIGTERM are refused at apply.
func TestParseRefusesWhatCantWork(t *testing.T) {
	cases := map[string]string{
		"kind: Service\nname: web\nspec: {run: {exec: x}, ports: [http], ready: {tcp: true, failures: -1}}":   "failures",
		"kind: Service\nname: web\nspec: {run: {exec: x}, ports: [http], ready: {tcp: true, timeout: -1s}}":   "timeout",
		"kind: Service\nname: web\nspec: {run: {exec: x}, ports: [http], alive: {tcp: true, every: -5s}}":     "every",
		"kind: Service\nname: web\nspec: {run: {exec: x}, ports: [http], alive: {tcp: true, grace: -5s}}":     "grace",
		"kind: Service\nname: web\nspec: {run: {exec: x}, ports: [{name: a, port: 80}, {name: b, port: 80}]}": "port 80 twice",
		"kind: Service\nname: web\nspec: {run: {exec: x}, stop: {signal: SIGTREM}}":                           "SIGTREM",
		"kind: Service\nname: web\nspec: {run: {exec: x}, stop: {timeout: -1s}}":                              "stop.timeout",
		"kind: Service\nname: web\nspec: {run: {exec: x}, files: [{path: a, content: b, onChange: SIGHUPP}]}": "SIGHUPP",
		"kind: Service\nname: web\nspec: {run: {exec: x}, files: [{path: a, content: b, mode: '70000'}]}":     "mode",
		"kind: Job\nname: j\nspec: {run: {exec: x}, backoff: -1s}":                                            "backoff",
		"kind: Job\nname: j\nspec: {run: {exec: x}, deadline: -1s}":                                           "deadline",
		"kind: Service\nname: web\nspec: {run: {exec: x}, rollout: {minReady: -1s}}":                          "minReady",
		"kind: Route\nname: r\nspec: {host: 'a.example.com', service: web, path: '/a b'}":                     "path",
		"kind: Route\nname: r\nspec: {host: '*.example.com?', service: web}":                                  "host",
		"kind: Service\nname: web\nspec: {run: {exec: x}, resources: {cpu: -1}}":                              "negative",
		"kind: Job\nname: j\nspec: {run: {exec: x}, resources: {limit: {memory: -5}}}":                        "negative",
		"kind: Job\nname: j\nspec: {run: {exec: x}, resources: {limit: {cpu: 5}}}":                            "10 millicores",
		"kind: Job\nname: j\nspec: {run: {exec: x}, resources: {cpu: 500, limit: {cpu: 250}}}":                "limit.cpu 250 is under the 500",
		"kind: Job\nname: j\nspec: {run: {exec: x}, resources: {memory: 512, limit: {memory: 256}}}":          "limit.memory 256 is under the 512",
		"kind: Job\nname: j\nspec: {run: {exec: x}, resources: {limit: {disk: 5}}}":                           "disk",
	}
	for doc, want := range cases {
		_, err := ParseYAML([]byte(doc))
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q: %v, want %q", doc, err, want)
		}
	}
	for _, doc := range []string{
		"kind: Service\nname: web\nspec: {run: {exec: x}, stop: {signal: SIGINT, timeout: 5s}, files: [{path: a, content: b, onChange: SIGHUP, mode: '0640'}]}",
		"kind: Service\nname: web\nspec: {run: {exec: x}, ports: [{name: a, port: 80}, {name: b}, {name: c}]}",
		"kind: Job\nname: j\nspec: {run: {exec: x}, resources: {cpu: 500, memory: 256, limit: {cpu: 2000, memory: 1024}}}",
		"kind: Job\nname: j\nspec: {run: {exec: x}, resources: {limit: {memory: 64}}}",
	} {
		if _, err := ParseYAML([]byte(doc)); err != nil {
			t.Errorf("%q: %v", doc, err)
		}
	}
}

// The quick ways through the types that take a string or something else
// answer as the slow ones did, at the edges too.
func TestStringOrOtherEdges(t *testing.T) {
	for in, want := range map[string]string{
		`{"a":"b"}`:                `{"a":"b"}`,
		`{"a":null}`:               `{"a":""}`,
		`{"a":1,"b":true,"c":"x"}`: `{"a":"1","b":"true","c":"x"}`,
		`{"a":1.5}`:                `{"a":"1.5"}`,
		`{}`:                       `{}`,
		`null`:                     `{}`,
		`{"a":"\u00e9\n\"q\""}`:    `{"a":"é\n\"q\""}`,
	} {
		var m StringMap
		if err := json.Unmarshal([]byte(in), &m); err != nil {
			t.Errorf("StringMap %s: %v", in, err)
			continue
		}
		if got, _ := json.Marshal(m); string(got) != want {
			t.Errorf("StringMap %s: %s, want %s", in, got, want)
		}
	}
	for _, in := range []string{`{"a":[1]}`, `{"a":{"b":"c"}}`, `[]`, `"a"`, `3`} {
		var m StringMap
		if err := json.Unmarshal([]byte(in), &m); err == nil {
			t.Errorf("StringMap took %s as %v", in, m)
		}
	}
	for in, want := range map[string]Duration{
		`"10s"`: Duration(10 * time.Second), `"1h30m"`: Duration(90 * time.Minute), `""`: 0, `null`: 0,
		`1500000000`: Duration(1500 * time.Millisecond), ` "5m" `: Duration(5 * time.Minute), `"\u0035s"`: Duration(5 * time.Second),
	} {
		var d Duration
		if err := json.Unmarshal([]byte(in), &d); err != nil || d != want {
			t.Errorf("Duration %s: %v, %v, want %v", in, time.Duration(d), err, time.Duration(want))
		}
	}
	for _, in := range []string{`"soon"`, `true`, `{}`, `[1]`, `1.5`, `"10"`} {
		var d Duration
		if err := json.Unmarshal([]byte(in), &d); err == nil {
			t.Errorf("Duration took %s as %v", in, time.Duration(d))
		}
	}
	for in, want := range map[string]Port{
		`"http"`: {Name: "http"}, `"http:8080"`: {Name: "http", Port: 8080}, `{"name":"http","port":80}`: {Name: "http", Port: 80},
		`"ht\u0074p:80"`: {Name: "http", Port: 80}, `null`: {},
	} {
		var p Port
		if err := json.Unmarshal([]byte(in), &p); err != nil || p != want {
			t.Errorf("Port %s: %+v, %v, want %+v", in, p, err, want)
		}
	}
	for _, in := range []string{`"http:x"`, `{"name":"http","prot":80}`, `8080`} {
		var p Port
		if err := json.Unmarshal([]byte(in), &p); err == nil {
			t.Errorf("Port took %s as %+v", in, p)
		}
	}
	for in, want := range map[string]string{
		`"a=b,!c"`: `{"!c":"","a":"b"}`, `{"a":"b"}`: `{"a":"b"}`, `null`: `{}`, `""`: `{}`, `{"a":1}`: `{"a":"1"}`,
	} {
		var s Selector
		if err := json.Unmarshal([]byte(in), &s); err != nil {
			t.Errorf("Selector %s: %v", in, err)
			continue
		}
		if got, _ := json.Marshal(map[string]string(s)); string(got) != want {
			t.Errorf("Selector %s: %s, want %s", in, got, want)
		}
	}
}

func TestResourceCaps(t *testing.T) {
	for _, c := range []struct {
		r           *Resources
		cpu, memory int
	}{
		{nil, 0, 0},
		{&Resources{CPU: 500}, 0, 0},
		{&Resources{CPU: 500, Memory: 256}, 0, 256},
		{&Resources{Memory: 256, Limit: &Limit{Memory: 1024}}, 0, 1024},
		{&Resources{CPU: 500, Memory: 256, Limit: &Limit{CPU: 2000}}, 2000, 256},
		{&Resources{Limit: &Limit{CPU: 1000, Memory: 64}}, 1000, 64},
	} {
		if cpu, memory := c.r.Caps(); cpu != c.cpu || memory != c.memory {
			t.Errorf("%+v: %d, %d; want %d, %d", c.r, cpu, memory, c.cpu, c.memory)
		}
	}
}
