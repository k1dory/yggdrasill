package main

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/miekg/dns"
)

// The gateway admits only holders of the sandbox's client certificate. The agent's own tools
// are configured with it; what runs in a nested container (npm in a Dockerfile, a service of a
// compose project) is not, and most of it could not be. The relay stands between: it ends the
// container's TLS under a root made for this pod and opens the request to the gateway with the
// sandbox's certificate. It decides nothing: which hosts, paths and methods pass is the
// gateway's policy, and the only address it ever dials is the gateway's.

// root is the pod's own certificate authority, trusted by nested containers only.
type root struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

const rootLife = 10 * 365 * 24 * time.Hour // a pod never lives that long; the key dies with it

func serial() (*big.Int, error) { return rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 127)) }

func newRoot() (*root, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	n, err := serial()
	if err != nil {
		return nil, err
	}
	now := time.Now()
	t := &x509.Certificate{SerialNumber: n, Subject: pkix.Name{CommonName: "agent-sandbox nested containers"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(rootLife), IsCA: true, BasicConstraintsValid: true, MaxPathLenZero: true,
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageCRLSign}
	der, err := x509.CreateCertificate(rand.Reader, t, t, key.Public(), key)
	if err != nil {
		return nil, err
	}
	cert, err := x509.ParseCertificate(der)
	return &root{cert: cert, key: key}, err
}

func (r *root) write(dir string) error {
	der, err := x509.MarshalECPrivateKey(r.key)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "ca.key"), pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: der}), 0o600); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "ca.crt"), r.pem(), 0o644)
}

func (r *root) pem() []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: r.cert.Raw})
}

func readRoot(dir string) (*root, error) {
	pair, err := tls.LoadX509KeyPair(filepath.Join(dir, "ca.crt"), filepath.Join(dir, "ca.key"))
	if err != nil {
		return nil, err
	}
	key, ok := pair.PrivateKey.(*ecdsa.PrivateKey)
	if !ok {
		return nil, errors.New("the pod root's key is not ECDSA")
	}
	cert, err := x509.ParseCertificate(pair.Certificate[0])
	return &root{cert: cert, key: key}, err
}

func (r *root) leaf(host string) (*tls.Certificate, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	n, err := serial()
	if err != nil {
		return nil, err
	}
	now := time.Now()
	t := &x509.Certificate{SerialNumber: n, Subject: pkix.Name{CommonName: host}, DNSNames: []string{host},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(397 * 24 * time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, t, r.cert, key.Public(), r.key)
	if err != nil {
		return nil, err
	}
	return &tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, nil
}

type relay struct {
	root    *root
	gateway string // address only; the port is the gateway's 443 (53 for DNS)
	port    string
	handler http.Handler

	mu     sync.Mutex
	leaves map[string]*tls.Certificate
}

// maxLeaves bounds the certificate cache: a container can ask for any name.
const maxLeaves = 1000

func newRelay(l layout, r *root) *relay {
	rl := &relay{root: r, gateway: l.gw, port: "443", leaves: map[string]*tls.Certificate{}}
	tr := &http.Transport{
		// Whatever the name, the connection goes to the gateway; the name travels as SNI and Host.
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return (&net.Dialer{Timeout: 10 * time.Second}).DialContext(ctx, "tcp", net.JoinHostPort(rl.gateway, rl.port))
		},
		DialTLSContext: nil, ForceAttemptHTTP2: true, MaxIdleConnsPerHost: 16, IdleConnTimeout: 90 * time.Second,
		TLSHandshakeTimeout: 10 * time.Second,
		DisableCompression:  true, // pass the body on as it came
		TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: gatewayRoots(l.certs),
			GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
				c, err := tls.LoadX509KeyPair(filepath.Join(l.certs, "tls.crt"), filepath.Join(l.certs, "tls.key"))
				return &c, err
			}},
	}
	rl.handler = &httputil.ReverseProxy{
		Transport: tr, FlushInterval: -1, ErrorLog: log.Default(),
		Rewrite: func(p *httputil.ProxyRequest) {
			p.Out.URL.Scheme, p.Out.URL.Host = "https", hostOnly(p.In.Host)
			p.Out.Host = hostOnly(p.In.Host)
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			if !errors.Is(err, context.Canceled) {
				log.Printf("relay: %s %s: %v", r.Method, r.Host, err)
			}
			http.Error(w, "sandbox gateway: "+err.Error(), http.StatusBadGateway)
		},
	}
	return rl
}

func gatewayRoots(dir string) *x509.CertPool {
	pool := x509.NewCertPool()
	if b, err := os.ReadFile(filepath.Join(dir, "gateway-ca.crt")); err != nil || !pool.AppendCertsFromPEM(b) {
		log.Printf("relay: no gateway root in %s: every request will fail (%v)", dir, err)
	}
	return pool
}

func hostOnly(h string) string {
	if host, _, err := net.SplitHostPort(h); err == nil {
		h = host
	}
	return strings.ToLower(strings.TrimSuffix(h, "."))
}

func (rl *relay) certificate(name string) (*tls.Certificate, error) {
	name = hostOnly(name)
	if _, ok := dns.IsDomainName(name); !ok || name == "" || net.ParseIP(name) != nil {
		return nil, fmt.Errorf("no server name in the TLS handshake (%q)", name)
	}
	rl.mu.Lock()
	defer rl.mu.Unlock()
	if c := rl.leaves[name]; c != nil {
		return c, nil
	}
	c, err := rl.root.leaf(name)
	if err != nil {
		return nil, err
	}
	if len(rl.leaves) >= maxLeaves {
		clear(rl.leaves)
	}
	rl.leaves[name] = c
	return c, nil
}

func (rl *relay) server() *http.Server {
	return &http.Server{Handler: rl.handler, ReadHeaderTimeout: 30 * time.Second, IdleTimeout: 2 * time.Minute, ErrorLog: log.Default(),
		TLSConfig: &tls.Config{MinVersion: tls.VersionTLS12, NextProtos: []string{"h2", "http/1.1"},
			GetCertificate: func(h *tls.ClientHelloInfo) (*tls.Certificate, error) { return rl.certificate(h.ServerName) }}}
}

// serveTransparent is the relay as nested containers meet it: DNS on ip:53 answers the names
// the gateway allows with ip itself, and ip:443 and ip:80 take the connections. Plain HTTP
// (apt's default) goes on over TLS: the gateway has no other door.
func (rl *relay) serveTransparent(ctx context.Context, ip string) error {
	pc, err := net.ListenPacket("udp", net.JoinHostPort(ip, "53"))
	if err != nil {
		return err
	}
	listen := func(port string) (ln net.Listener) {
		if err == nil {
			ln, err = net.Listen("tcp", net.JoinHostPort(ip, port))
		}
		return ln
	}
	dl, tl, hl := listen("53"), listen("443"), listen("80")
	if err != nil {
		return err
	}
	h := dns.HandlerFunc(func(w dns.ResponseWriter, q *dns.Msg) { rl.serveDNS(w, q, net.ParseIP(ip)) })
	srv := rl.server()
	errs := make(chan error, 4)
	go func() { errs <- (&dns.Server{PacketConn: pc, Handler: h}).ActivateAndServe() }()
	go func() { errs <- (&dns.Server{Listener: dl, Handler: h}).ActivateAndServe() }()
	go func() { errs <- srv.ServeTLS(tl, "", "") }()
	go func() { errs <- srv.Serve(hl) }()
	select {
	case err := <-errs:
		return err
	case <-ctx.Done():
		_ = srv.Close()
		return ctx.Err()
	}
}

// serveDNS asks the gateway's resolver and puts the relay's address where it answers with its own.
func (rl *relay) serveDNS(w dns.ResponseWriter, q *dns.Msg, self net.IP) {
	c := &dns.Client{Timeout: 5 * time.Second}
	if _, ok := w.RemoteAddr().(*net.TCPAddr); ok {
		c.Net = "tcp"
	}
	a, _, err := c.Exchange(q, net.JoinHostPort(rl.gateway, "53"))
	if err != nil {
		log.Printf("relay: dns: %v", err)
		a = new(dns.Msg)
		a.SetRcode(q, dns.RcodeServerFailure)
	}
	for _, rr := range a.Answer {
		if r, ok := rr.(*dns.A); ok && r.A.String() == rl.gateway {
			r.A = self.To4()
		}
	}
	_ = w.WriteMsg(a)
}

// serveProxy is the relay as an HTTP proxy, for podman's own pulls from the pod's namespace.
func (rl *relay) serveProxy(ctx context.Context, ln net.Listener) error {
	inner := rl.server()
	conns := chanListener{conns: make(chan net.Conn), done: ctx.Done()}
	go func() { _ = inner.ServeTLS(conns, "", "") }()
	srv := &http.Server{ReadHeaderTimeout: 30 * time.Second, ErrorLog: log.Default(), Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect {
			if u, err := url.Parse(r.RequestURI); err != nil || !u.IsAbs() {
				http.Error(w, "this is a proxy", http.StatusBadRequest)
				return
			}
			rl.handler.ServeHTTP(w, r)
			return
		}
		if _, port, err := net.SplitHostPort(r.Host); err != nil || port != "443" {
			http.Error(w, "only port 443 leaves the sandbox", http.StatusForbidden)
			return
		}
		hj, ok := w.(http.Hijacker)
		if !ok {
			http.Error(w, "CONNECT needs HTTP/1.1", http.StatusBadRequest)
			return
		}
		c, buf, err := hj.Hijack()
		if err != nil {
			return
		}
		if _, err := io.WriteString(c, "HTTP/1.1 200 Connection established\r\n\r\n"); err != nil {
			c.Close()
			return
		}
		select {
		case conns.conns <- bufferedConn{c, buf.Reader}:
		case <-ctx.Done():
			c.Close()
		}
	})}
	go func() { <-ctx.Done(); _ = srv.Close(); _ = inner.Close() }()
	return srv.Serve(ln)
}

// bufferedConn is a hijacked connection with what the server had read ahead of the hijack.
type bufferedConn struct {
	net.Conn
	r *bufio.Reader
}

func (c bufferedConn) Read(p []byte) (int, error) { return c.r.Read(p) }

// chanListener is a net.Listener over connections accepted elsewhere, until done.
type chanListener struct {
	conns chan net.Conn
	done  <-chan struct{}
}

func (l chanListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}
func (l chanListener) Close() error   { return nil }
func (l chanListener) Addr() net.Addr { return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)} }
