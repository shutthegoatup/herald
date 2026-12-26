package email

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/emersion/go-smtp"
)

// certificate is a self-signed certificate for 127.0.0.1, and a pool that trusts it.
func certificate(t *testing.T) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "relay.test"},
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, NotBefore: time.Now().Add(-time.Hour),
		NotAfter: time.Now().Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(leaf)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}, pool
}

func tlsRelay(t *testing.T, offer bool) (*relay, *x509.CertPool) {
	t.Helper()
	cert, pool := certificate(t)
	r := &relay{release: make(chan struct{})}
	s := smtp.NewServer(smtp.BackendFunc(func(c *smtp.Conn) (smtp.Session, error) {
		return &session{r: r, c: c}, nil
	}))
	s.Domain = "relay.test"
	s.AllowInsecureAuth = true // so only the sender's policy keeps the login off a clear connection
	if offer {
		s.TLSConfig = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	r.addr = l.Addr().String()
	go func() { _ = s.Serve(l) }()
	t.Cleanup(func() {
		close(r.release)
		_ = s.Close()
	})
	return r, pool
}

func startTLSSender(t *testing.T, r *relay, pool *x509.CertPool) *Sender {
	t.Helper()
	host, port, _ := net.SplitHostPort(r.addr)
	p, _ := strconv.Atoi(port)
	s, err := NewSender(Options{
		Host: host, Port: p, Security: StartTLS, Username: "herald", Password: "secret",
		TLSConfig: &tls.Config{RootCAs: pool, ServerName: host, MinVersion: tls.VersionTLS12},
	})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestStartTLSLogsInAndSends(t *testing.T) {
	t.Parallel()
	r, pool := tlsRelay(t, true)
	if res := startTLSSender(t, r, pool).Send(t.Context(), message()); res.Outcome != Accepted {
		t.Fatalf("%+v; want accepted", res)
	}
	if len(r.received()) != 1 || len(r.auth) != 1 {
		t.Errorf("the relay received %d messages and %d logins, want 1 of each", len(r.received()), len(r.auth))
	}
}

func TestARelayWithoutStartTLSIsSentNothing(t *testing.T) {
	t.Parallel()
	r, pool := tlsRelay(t, false)
	if res := startTLSSender(t, r, pool).Send(t.Context(), message()); res.Outcome == Accepted || res.Err == nil {
		t.Fatalf("%+v; want a failure", res)
	}
	if len(r.received()) != 0 || len(r.auth) != 0 {
		t.Errorf("the relay received %d messages and %d logins in the clear, want none", len(r.received()), len(r.auth))
	}
}
