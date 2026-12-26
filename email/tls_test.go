package email

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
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

type relayTLS int

const (
	noTLS relayTLS = iota
	offersStartTLS
	implicitTLS
)

func tlsRelay(t *testing.T, mode relayTLS) (*relay, *x509.CertPool) {
	t.Helper()
	cert, pool := certificate(t)
	r := &relay{release: make(chan struct{})}
	s := smtp.NewServer(smtp.BackendFunc(func(c *smtp.Conn) (smtp.Session, error) {
		return &session{r: r, c: c}, nil
	}))
	s.Domain = "relay.test"
	s.AllowInsecureAuth = true // so only the sender's policy keeps the login off a clear connection
	config := &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	switch mode {
	case offersStartTLS:
		s.TLSConfig = config
	case implicitTLS:
		l = tls.NewListener(l, config)
	}
	r.addr = l.Addr().String()
	go func() { _ = s.Serve(l) }()
	t.Cleanup(func() {
		close(r.release)
		_ = s.Close()
	})
	return r, pool
}

func tlsSender(t *testing.T, r *relay, security Security, pool *x509.CertPool) *Sender {
	t.Helper()
	host, port, _ := net.SplitHostPort(r.addr)
	p, _ := strconv.Atoi(port)
	s, err := NewSender(Options{
		Host: host, Port: p, Security: security, Username: "herald", Password: "secret",
		TLSConfig: &tls.Config{RootCAs: pool, ServerName: host, MinVersion: tls.VersionTLS12},
	})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestStartTLSLogsInAndSends(t *testing.T) {
	t.Parallel()
	r, pool := tlsRelay(t, offersStartTLS)
	if res := tlsSender(t, r, StartTLS, pool).Send(t.Context(), message()); res.Outcome != Accepted {
		t.Fatalf("%+v; want accepted", res)
	}
	if len(r.received()) != 1 || len(r.logins()) != 1 {
		t.Errorf("the relay received %d messages and %d logins, want 1 of each", len(r.received()), len(r.logins()))
	}
}

func TestARelayWithoutStartTLSIsSentNothing(t *testing.T) {
	t.Parallel()
	r, pool := tlsRelay(t, noTLS)
	if res := tlsSender(t, r, StartTLS, pool).Send(t.Context(), message()); res.Outcome != Refused || res.Step != StepTLS || !errors.Is(res.Err, ErrNoStartTLS) {
		t.Fatalf("%+v; want refused at TLS: STARTTLS isn't offered", res)
	}
	if len(r.received()) != 0 || len(r.logins()) != 0 {
		t.Errorf("the relay received %d messages and %d logins in the clear, want none", len(r.received()), len(r.logins()))
	}
}

func TestImplicitTLSLogsInAndSends(t *testing.T) {
	t.Parallel()
	r, pool := tlsRelay(t, implicitTLS)
	if res := tlsSender(t, r, ImplicitTLS, pool).Send(t.Context(), message()); res.Outcome != Accepted {
		t.Fatalf("%+v; want accepted", res)
	}
	if len(r.received()) != 1 || len(r.logins()) != 1 {
		t.Errorf("the relay received %d messages and %d logins, want 1 of each", len(r.received()), len(r.logins()))
	}
}

func TestARelayWithAnUntrustedCertificateIsSentNothing(t *testing.T) {
	t.Parallel()
	for name, mode := range map[Security]relayTLS{StartTLS: offersStartTLS, ImplicitTLS: implicitTLS} {
		r, _ := tlsRelay(t, mode)
		if res := tlsSender(t, r, name, x509.NewCertPool()).Send(t.Context(), message()); res.Outcome != Deferred || res.Step != StepTLS {
			t.Errorf("security %d: %+v; want deferred at TLS", name, res)
		}
		if len(r.received()) != 0 || len(r.logins()) != 0 {
			t.Errorf("security %d: the relay received %d messages and %d logins, want none", name, len(r.received()), len(r.logins()))
		}
	}
}

// A TLSConfig that names no server, as one made only to trust a private CA, verifies the
// relay's certificate against Host.
func TestATLSConfigWithoutAServerNameVerifiesTheHost(t *testing.T) {
	t.Parallel()
	for security, mode := range map[Security]relayTLS{StartTLS: offersStartTLS, ImplicitTLS: implicitTLS} {
		r, pool := tlsRelay(t, mode)
		host, port, _ := net.SplitHostPort(r.addr)
		p, _ := strconv.Atoi(port)
		s, err := NewSender(Options{Host: host, Port: p, Security: security, TLSConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}})
		if err != nil {
			t.Fatal(err)
		}
		if res := s.Send(t.Context(), message()); res.Outcome != Accepted {
			t.Errorf("security %d: %+v; want accepted", security, res)
		}
	}
}
