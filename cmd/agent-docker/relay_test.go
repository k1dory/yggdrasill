package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/miekg/dns"
)

// startRelay is a relay in front of a gateway that admits only the sandbox's certificate and
// answers with what it saw. The client trusts the pod's root and nothing else.
func startRelay(t *testing.T) (proxy string, client *http.Client, rl *relay) {
	t.Helper()
	dir := t.TempDir()
	ca, err := newRoot()
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := ca.leaf("allowed.example")
	if err != nil {
		t.Fatal(err)
	}
	identity, err := ca.leaf("sandbox")
	if err != nil {
		t.Fatal(err)
	}
	key, err := x509.MarshalPKCS8PrivateKey(identity.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	for name, b := range map[string][]byte{
		"gateway-ca.crt": ca.pem(),
		"tls.crt":        pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: identity.Certificate[0]}),
		"tls.key":        pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key}),
	} {
		if err := os.WriteFile(filepath.Join(dir, name), b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	gw := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		fmt.Fprintf(w, "%s %s%s sni=%s cert=%s body=%s", r.Method, r.Host, r.URL.Path, r.TLS.ServerName, r.TLS.PeerCertificates[0].Subject.CommonName, body)
	}))
	gw.TLS = &tls.Config{ClientAuth: tls.RequireAnyClientCert, Certificates: []tls.Certificate{*leaf}}
	gw.StartTLS()
	t.Cleanup(gw.Close)

	pod, err := newRoot()
	if err != nil {
		t.Fatal(err)
	}
	rl = newRelay(layout{certs: dir, gw: "127.0.0.1"}, pod)
	_, rl.port, _ = net.SplitHostPort(gw.Listener.Addr().String())
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = rl.serveProxy(ctx, ln) }()
	pool := x509.NewCertPool()
	pool.AddCert(pod.cert)
	proxyURL := &url.URL{Scheme: "http", Host: ln.Addr().String()}
	client = &http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(proxyURL), TLSClientConfig: &tls.Config{RootCAs: pool}}}
	return ln.Addr().String(), client, rl
}

func TestRelayPresentsTheSandboxsCertificate(t *testing.T) {
	_, client, _ := startRelay(t)
	for _, scheme := range []string{"https", "http"} { // plain HTTP reaches the gateway over TLS too
		resp, err := client.Post(scheme+"://allowed.example/a", "text/plain", strings.NewReader("hi"))
		if err != nil {
			t.Fatalf("%s: %v", scheme, err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if got, want := string(b), "POST allowed.example/a sni=allowed.example cert=sandbox body=hi"; got != want {
			t.Errorf("%s: gateway saw %q, want %q", scheme, got, want)
		}
	}
}

// A gateway that cannot prove the name is not talked to: the relay is no way around TLS.
func TestRelayChecksTheGatewaysCertificate(t *testing.T) {
	_, client, _ := startRelay(t)
	resp, err := client.Get("https://other.example/")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("a gateway without a certificate for the name: %s, want 502", resp.Status)
	}
}

func TestProxyConnectsToPort443Only(t *testing.T) {
	proxy, _, _ := startRelay(t)
	c, err := net.Dial("tcp", proxy)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	fmt.Fprint(c, "CONNECT allowed.example:22 HTTP/1.1\r\nHost: allowed.example:22\r\n\r\n")
	resp, err := http.ReadResponse(bufio.NewReader(c), nil)
	if err != nil || resp.StatusCode != http.StatusForbidden {
		t.Fatalf("CONNECT to port 22: %v %v, want 403", resp, err)
	}
}

func TestCertificatesAreForNamesOnlyAndTheCacheIsBounded(t *testing.T) {
	_, _, rl := startRelay(t)
	for _, name := range []string{"", "10.0.0.1", "::1"} {
		if _, err := rl.certificate(name); err == nil {
			t.Errorf("a certificate for %q", name)
		}
	}
	a, err := rl.certificate("Allowed.Example.")
	if err != nil {
		t.Fatal(err)
	}
	if b, _ := rl.certificate("allowed.example"); a != b {
		t.Error("the same name got two certificates")
	}
	for i := range maxLeaves {
		rl.leaves[fmt.Sprint(i)] = a
	}
	if _, err := rl.certificate("one-more.example"); err != nil || len(rl.leaves) > maxLeaves {
		t.Errorf("cache of %d, %v", len(rl.leaves), err)
	}
}

type dnsAnswer struct {
	dns.ResponseWriter
	msg *dns.Msg
}

func (w *dnsAnswer) WriteMsg(m *dns.Msg) error { w.msg = m; return nil }
func (w *dnsAnswer) RemoteAddr() net.Addr      { return &net.UDPAddr{} }

// Without an answer from the gateway's resolver the container hears of a failure, not of an
// address and not of a name that does not exist.
func TestDNSFailureIsServfail(t *testing.T) {
	pod, err := newRoot()
	if err != nil {
		t.Fatal(err)
	}
	rl := newRelay(layout{certs: t.TempDir(), gw: "not-an-address"}, pod)
	q := new(dns.Msg)
	q.SetQuestion("allowed.example.", dns.TypeA)
	w := &dnsAnswer{}
	rl.serveDNS(w, q, net.ParseIP(relayIP))
	if w.msg == nil || w.msg.Rcode != dns.RcodeServerFailure || len(w.msg.Answer) != 0 {
		t.Fatalf("answer %v", w.msg)
	}
}

// Nothing of the proxy is left behind when it ends.
func TestTheProxyLeavesNoGoroutine(t *testing.T) {
	rl := newRelay(layout{certs: t.TempDir(), gw: "127.0.0.1"}, nil)
	before := runtime.NumGoroutine()
	for range 20 {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- rl.serveProxy(ctx, ln) }()
		cancel()
		<-done
	}
	after := 0
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		if after = runtime.NumGoroutine(); after < before+20 {
			return
		}
	}
	t.Errorf("%d goroutines, %d before twenty proxies came and went", after, before)
}
