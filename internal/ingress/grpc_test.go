package ingress

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/zoctl/nothing/internal/spec"
)

func TestGRPCRoute(t *testing.T) {
	const manifest = "kind: Route\nname: rpc\nspec: {host: web.example.com, service: web, path: /echo, grpc: "
	for _, bad := range []string{"null", `"true"`, "1"} {
		if _, err := spec.ParseYAML([]byte(manifest + bad + "}")); err == nil {
			t.Errorf("accepted grpc: %s", bad)
		}
	}
	o, err := spec.ParseYAML([]byte(manifest + "true}"))
	if err != nil {
		t.Fatal(err)
	}
	d := &failedDial{}
	r := New(Config{Transport: d})
	r.Update(append(canaryObjects(t, 50, "grpc: true"), o...))
	call := func(path, method, media string, proto int, want int) {
		t.Helper()
		req := httptest.NewRequest(method, "http://web.example.com"+path, strings.NewReader("data"))
		req.ProtoMajor = proto
		req.Header.Set("Content-Type", media)
		req.Header.Set("Idempotency-Key", "once")
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		if rec.Code != want {
			t.Fatalf("%s %s %s HTTP/%d: got %d want %d", method, path, media, proto, rec.Code, want)
		}
	}
	call("/split", "POST", "application/grpc", 1, 400)
	call("/split", "GET", "application/grpc", 2, 400)
	for _, bad := range []string{"application/grpc-web", "application/grpc+", "application/json", ""} {
		call("/split", "POST", bad, 2, 415)
	}
	if len(d.attempts) != 0 {
		t.Fatalf("invalid requests forwarded: %v", d.attempts)
	}
	// An invalid call doesn't advance the split. Even a small, keyed RPC on
	// a single-Service Route must not be replayed after a failed dial.
	for i, path := range []string{"/split", "/split", "/echo/Send"} {
		call(path, http.MethodPost, "application/grpc", 2, 502)
		if len(d.attempts) != i+1 || strings.HasSuffix(d.attempts[i], ":21000") != (i == 1) {
			t.Fatalf("unexpected attempts: %v", d.attempts)
		}
	}
}

func TestGRPCTLSIsolation(t *testing.T) {
	r := New(Config{})
	data := map[string]string{"ca": testCA(t)}
	plain, err := r.transport("tls", data, "web.nothing", false)
	if err != nil {
		t.Fatal(err)
	}
	rpc, err := r.transport("tls", data, "web.nothing", true)
	if err != nil {
		t.Fatal(err)
	}
	if rpc == plain || plain.TLSClientConfig.VerifyConnection != nil || !rpc.Protocols.HTTP2() || rpc.Protocols.HTTP1() {
		t.Fatal("gRPC changed ordinary HTTPS negotiation")
	}
}
