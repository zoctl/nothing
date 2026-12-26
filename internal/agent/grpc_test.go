package agent

import (
	"context"
	"crypto/tls"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/ingress"
	"github.com/zoctl/nothing/internal/spec"
)

func TestIngressH2C(t *testing.T) {
	const base = "advertise: a:1\nservers: [a:1]\ntoken: x\n"
	if _, err := Parse([]byte(base + "dns: {h2c: true}")); err == nil {
		t.Fatal("DNS accepted h2c")
	}
	if (&Listen{}).ingressServer(nil).Protocols != nil {
		t.Fatal("changed default HTTP protocols")
	}
	cfg, err := Parse([]byte(base + `ingress: {listen: ":8090", h2c: true}`))
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"h2c", "tls", "no-h2"} {
		t.Run(mode, func(t *testing.T) { testIngressRPC(t, cfg.Ingress, mode, nil) })
	}
}

func TestIngressHTTPSRPC(t *testing.T) {
	files := newCA(t).node(t, "rpc.example.com")
	listener := &Listen{Listen: ":8090", TLS: IngressTLS{Cert: files.Cert, Key: files.Key}}
	client, err := files.client()
	if err != nil {
		t.Fatal(err)
	}
	testIngressRPC(t, listener, "tls", client)
}

func testIngressRPC(t *testing.T, listener *Listen, mode string, client *tls.Config) {
	scheme := "http"
	if client != nil {
		scheme = "https"
	}
	routes, err := spec.ParseYAML([]byte(`kind: Route
name: echo
spec: {host: rpc.example.com, path: /example.Echo, grpc: true, service: echo, port: rpc}`))
	if err != nil {
		t.Fatal(err)
	}
	node := &spec.Node{Meta: spec.Meta{Kind: spec.KindNode, Name: "n"}, Status: spec.NodeStatus{IP: "10.0.0.1", Ready: true}}
	in := &spec.Instance{
		Meta:   spec.Meta{Kind: spec.KindInstance, Name: "echo-1", Owner: "Service/echo"},
		Spec:   spec.InstanceSpec{Node: "n", Desired: spec.DesiredRun, Ports: map[string]int{"rpc": 20001}},
		Status: spec.InstanceStatus{Phase: spec.PhaseRunning, Ready: true},
	}

	// The second message waits for the first reply, even with a known request
	// length. Buffering the RPC on either hop would deadlock this exchange.
	const frame = "\x00\x00\x00\x00\x02\x08\x01"
	const path = "/example.Echo/Chat"
	backend := newPipes()
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if mode == "no-h2" || (r.TLS != nil) != (mode == "tls") {
			t.Errorf("unexpected backend protocol in %s", mode)
		}
		if r.ProtoMajor != 2 || r.URL.Path != path || r.Host != "rpc.example.com" ||
			r.Header.Get("X-Forwarded-Proto") != scheme || r.Header.Get("Te") != "trailers" || r.Header.Get("Grpc-Timeout") != "10S" {
			t.Errorf("wrong request %s %s %s %v", r.Proto, r.Host, r.URL.Path, r.Header)
		}
		w.Header().Set("Content-Type", "application/grpc")
		prefix := http.TrailerPrefix
		if mode == "h2c" {
			w.Header().Set("Trailer", "Grpc-Status, Grpc-Message")
			prefix = ""
		}
		for range 2 {
			if _, err := io.CopyN(w, r.Body, int64(len(frame))); err != nil {
				t.Error(err)
				return
			}
			w.(http.Flusher).Flush()
		}
		w.Header().Set(prefix+"Grpc-Status", "7")
		w.Header().Set(prefix+"Grpc-Message", "denied")
	})}
	defer srv.Close()
	srv.Protocols = new(http.Protocols)
	if mode == "h2c" {
		srv.Protocols.SetUnencryptedHTTP2(true)
		go srv.Serve(backend)
	} else {
		ca := newCA(t)
		files := ca.node(t, "echo.nothing")
		pair, err := tls.LoadX509KeyPair(files.Cert, files.Key)
		if err != nil {
			t.Fatal(err)
		}
		srv.TLSConfig = &tls.Config{Certificates: []tls.Certificate{pair}}
		srv.Protocols.SetHTTP2(mode == "tls")
		srv.Protocols.SetHTTP1(mode == "no-h2")
		go srv.ServeTLS(backend, "", "")
		route, err := spec.Decode[spec.RouteSpec, spec.RouteStatus](routes[0])
		if err != nil {
			t.Fatal(err)
		}
		route.Spec.BackendTLS = "rpc-ca"
		sec := &spec.Secret{Meta: spec.Meta{Kind: spec.KindSecret, Name: "rpc-ca"}, Spec: spec.SecretSpec{Data: spec.StringMap{"ca": string(ca.cert)}}}
		routes = []*spec.Object{route.Object(), sec.Object()}
	}
	router := ingress.New(ingress.Config{DialContext: backend.dial})
	router.Update(append(routes, node.Object(), in.Object()))
	front := newPipes()
	var traffic upgradeTraffic
	proxy := listener.ingressServer(traffic.ingress(router))
	if proxy.Addr != ":8090" || listener.H2C && (!proxy.Protocols.HTTP1() || !proxy.Protocols.UnencryptedHTTP2()) {
		t.Fatal("missing listener or protocol")
	}
	tc, err := listener.TLS.server()
	if err != nil {
		t.Fatal(err)
	}
	go serve(proxy, front, tc, false)
	defer proxy.Close()
	tr := &http.Transport{DialContext: front.dial, Protocols: new(http.Protocols), TLSClientConfig: client}
	tr.Protocols.SetUnencryptedHTTP2(client == nil)
	tr.Protocols.SetHTTP2(client != nil)
	defer tr.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	reader, writer := io.Pipe()
	defer writer.Close()
	var body io.Reader = reader
	if mode == "no-h2" {
		body = strings.NewReader(frame + frame)
	}
	req, err := http.NewRequestWithContext(ctx, "POST", scheme+"://rpc.example.com"+path, body)
	if err != nil {
		t.Fatal(err)
	}
	req.ContentLength = 2 * int64(len(frame))
	req.Header.Set("Content-Type", "application/grpc+proto")
	req.Header.Set("Grpc-Timeout", "10S")
	if mode != "no-h2" {
		go func() { io.WriteString(writer, frame) }()
	}
	res, err := tr.RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if mode == "no-h2" {
		if res.StatusCode != http.StatusBadGateway {
			t.Fatalf("HTTP/1 backend: %s", res.Status)
		}
		return
	}
	if res.StatusCode != 200 || res.ProtoMajor != 2 || res.Header.Get("Content-Type") != "application/grpc" {
		t.Fatalf("reply: %s %s %v", res.Proto, res.Status, res.Header)
	}
	buf := make([]byte, len(frame))
	if _, err := io.ReadFull(res.Body, buf); err != nil || string(buf) != frame {
		t.Fatalf("first reply %x: %v", buf, err)
	}
	if traffic.idle(true) {
		t.Fatal("upgrade allowed mid-stream")
	}
	if _, err := io.WriteString(writer, frame); err != nil {
		t.Fatal(err)
	}
	writer.Close()
	rest, err := io.ReadAll(res.Body)
	if err != nil || string(rest) != frame || res.Trailer.Get("Grpc-Status") != "7" || res.Trailer.Get("Grpc-Message") != "denied" {
		t.Fatalf("last reply %x %v: %v", rest, res.Trailer, err)
	}
}
