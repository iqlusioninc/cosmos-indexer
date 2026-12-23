// Integration test only. Bridge the Node wallet's local HTTP connection to
// one TLS-verified QUIC session and forward it to the real Rust demo.
package http3lab

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
)

const binary = "../../target/debug/cosmos-edge"

func demo(t *testing.T, ctx context.Context) *url.URL {
	t.Helper()
	cmd := exec.CommandContext(ctx, binary, "demo")
	cmd.Env = append(os.Environ(), "EDGE_PORT=0")
	pipe, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	line, err := bufio.NewReader(pipe).ReadString('\n')
	if err != nil {
		t.Fatal("demo startup", err, line)
	}
	host, err := url.Parse(strings.TrimSpace(strings.TrimPrefix(line, "Synthetic local demo at ")))
	if err != nil || host.Scheme != "http" || host.Hostname() != "127.0.0.1" || host.Port() == "" {
		t.Fatal("invalid demo address")
	}
	return host
}

// Trust one short-lived, process-local test certificate. Never alter the
// machine trust store or suppress certificate or hostname verification.
func credentials(t *testing.T) (*tls.Config, *tls.Config) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	leaf := &x509.Certificate{
		SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour),
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, KeyUsage: x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, leaf, leaf, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(cert)
	server := &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}}
	client := &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots}
	return server, client
}

func socket(t *testing.T) net.PacketConn {
	t.Helper()
	conn, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func proxy(target *url.URL, transport http.RoundTripper) *httputil.ReverseProxy {
	return &httputil.ReverseProxy{
		Rewrite:       func(p *httputil.ProxyRequest) { p.SetURL(target) },
		Transport:     transport,
		FlushInterval: -1,
	}
}

func TestWalletHTTP3(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	backend := demo(t, ctx)
	serverTLS, clientTLS := credentials(t)
	upstream := &http.Transport{DisableCompression: true}
	t.Cleanup(upstream.CloseIdleConnections)
	forward := proxy(backend, upstream)
	var sessions, streams, reads, pages atomic.Int32
	history := regexp.MustCompile("^/history/[a-f0-9]{64}[.]pb[.]zst$")
	server := &http3.Server{
		TLSConfig: serverTLS,
		ConnContext: func(ctx context.Context, _ *quic.Conn) context.Context {
			sessions.Add(1)
			return ctx
		},
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.ProtoMajor != 3 || r.TLS == nil || r.TLS.NegotiatedProtocol != "h3" || r.URL.RawQuery != "" {
				http.Error(w, "expected HTTP/3 without query parameters", 400)
				return
			}
			switch {
			case r.Method == "POST" && r.URL.Path == "/v1/sync":
				reads.Add(1)
			case r.Method == "POST" && r.URL.Path == "/v1/stream":
				streams.Add(1)
			case r.Method == "GET" && history.MatchString(r.URL.Path):
				pages.Add(1)
			default:
				http.NotFound(w, r)
				return
			}
			forward.ServeHTTP(w, r)
		}),
	}
	listener := socket(t)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })
	target := &url.URL{Scheme: "https", Host: listener.LocalAddr().String()}
	dialer := &quic.Transport{Conn: socket(t)}
	t.Cleanup(func() { _ = dialer.Close() })
	h3 := &http3.Transport{
		TLSClientConfig:    clientTLS,
		DisableCompression: true,
		Dial: func(ctx context.Context, addr string, tc *tls.Config, qc *quic.Config) (*quic.Conn, error) {
			if addr != target.Host {
				return nil, errors.New("unexpected HTTP/3 origin")
			}
			return dialer.Dial(ctx, listener.LocalAddr(), tc, qc)
		},
	}
	t.Cleanup(func() { _ = h3.Close() })
	bridge := proxy(target, h3)
	bridge.ModifyResponse = func(r *http.Response) error {
		if r.ProtoMajor != 3 || r.TLS == nil || r.TLS.NegotiatedProtocol != "h3" || len(r.TLS.VerifiedChains) == 0 {
			return errors.New("unverified HTTP/3 response")
		}
		r.Header.Set("X-Lab-Protocol", "h3")
		return nil
	}
	client := httptest.NewServer(bridge)
	t.Cleanup(client.Close)
	cmd := exec.CommandContext(ctx, "node", "../../extension/tests/http3.mjs", client.URL, binary)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		t.Fatal(err)
	}
	t.Logf("TLS QUIC sessions=%d SSE=%d sync=%d history=%d", sessions.Load(), streams.Load(), reads.Load(), pages.Load())
	if sessions.Load() != 1 || streams.Load() != 1 || reads.Load() < 203 || pages.Load() != 100 {
		t.Fatal("expected all requests to share a single negotiated connection")
	}
}
