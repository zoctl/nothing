package spec

import (
	"testing"
)

const benchService = `
kind: Service
name: web
labels: {team: web}
spec:
  replicas: 3
  placement: {nodes: {ssd: "true"}, prefer: {zone: a}, spread: node}
  rollout: {surge: 1, unavailable: 0, minReady: 10s}
  ports: [http, "metrics:9100"]
  run: {exec: "local/web -listen :${port.http}"}
  env: {DATABASE_URL: "${secret.web.databaseURL}", MODE: production, PORT: 8080}
  files:
    - {path: local/app.conf, content: "peer ${node.ip}", onChange: SIGHUP}
  ready: {http: /healthz, port: http, every: 10s, timeout: 2s}
  resources: {cpu: 250, memory: 128}
  stop: {signal: SIGINT, timeout: 30s}
`

func benchObjects(b *testing.B) (svc, inst *Object) {
	b.Helper()
	objs, err := ParseYAML([]byte(benchService))
	if err != nil {
		b.Fatal(err)
	}
	s, err := Decode[ServiceSpec, ServiceStatus](objs[0])
	if err != nil {
		b.Fatal(err)
	}
	in := &Instance{Meta: Meta{Kind: KindInstance, Name: "web-00001", Owner: "Service/web", Labels: map[string]string{"service": "web"}},
		Spec:   InstanceSpec{Node: "node1", Generation: 1, Template: s.Spec.Template, Ports: map[string]int{"http": 20000, "metrics": 9100}, Restart: RestartAlways, Desired: DesiredRun},
		Status: InstanceStatus{Phase: PhaseRunning, Ready: true}}
	return s.Object(), in.Object()
}

// What the controllers do to every instance on every pass, and the agents
// to each of theirs on every change.
func BenchmarkDecodeInstance(b *testing.B) {
	_, o := benchObjects(b)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := Decode[InstanceSpec, InstanceStatus](o); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDecodeService(b *testing.B) {
	o, _ := benchObjects(b)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := Decode[ServiceSpec, ServiceStatus](o); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkEncodeInstance(b *testing.B) {
	_, o := benchObjects(b)
	in, err := Decode[InstanceSpec, InstanceStatus](o)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		in.Object()
	}
}

func BenchmarkParseYAML(b *testing.B) {
	doc := []byte(benchService)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := ParseYAML(doc); err != nil {
			b.Fatal(err)
		}
	}
}
