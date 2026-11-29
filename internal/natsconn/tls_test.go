package natsconn

import (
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
	"math/big"
	"net"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nkeys"

	"github.com/mrrobertkent/hookgate/internal/config"
	"github.com/mrrobertkent/hookgate/internal/testutil"
)

type certPair struct{ cert, key []byte }

func issue(t *testing.T, tmpl, parent *x509.Certificate, parentKey *ecdsa.PrivateKey) (certPair, *x509.Certificate, *ecdsa.PrivateKey) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	if parent == nil {
		parent, parentKey = tmpl, key
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, parent, &key.PublicKey, parentKey)
	if err != nil {
		t.Fatal(err)
	}
	cert, _ := x509.ParseCertificate(der)
	kder, _ := x509.MarshalECPrivateKey(key)
	return certPair{
		cert: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		key:  pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: kder}),
	}, cert, key
}

func writeFile(t *testing.T, dir, name string, b []byte) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, b, 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

// Mutual TLS with a private CA: the client verifies the server against tls.ca and presents tls.cert.
func TestMutualTLS(t *testing.T) {
	now := time.Now()
	caPEM, ca, caKey := issue(t, &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test ca"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageCertSign}, nil, nil)
	srvPEM, _, _ := issue(t, &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "nats"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}, ca, caKey)
	cliPEM, _, _ := issue(t, &x509.Certificate{SerialNumber: big.NewInt(3), Subject: pkix.Name{CommonName: "hookgate"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}, ca, caKey)

	srvCert, err := tls.X509KeyPair(srvPEM.cert, srvPEM.key)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(caPEM.cert)
	s := testutil.RunServer(t, func(o *server.Options) {
		o.TLS, o.TLSVerify = true, true
		o.TLSConfig = &tls.Config{Certificates: []tls.Certificate{srvCert}, ClientCAs: pool,
			ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS12}
	})

	dir := t.TempDir()
	tlsCfg := &config.TLS{
		CA:   &config.SecretRef{File: writeFile(t, dir, "ca.pem", caPEM.cert)},
		Cert: &config.SecretRef{File: writeFile(t, dir, "cert.pem", cliPEM.cert)},
		Key:  &config.SecretRef{File: writeFile(t, dir, "key.pem", cliPEM.key)},
	}
	cfg := conn([]string{"tls://127.0.0.1:" + itoaPort(s)}, func(c *config.NATSConnection) { c.None = true; c.TLS = tlsCfg })
	c, err := Connect("test", cfg, discard, Callbacks{})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.WaitConnected(ctx); err != nil {
		t.Fatalf("not connected over mutual TLS: %v", err)
	}

	// A key that does not belong to the certificate is a configuration fault.
	otherPEM, _, _ := issue(t, &x509.Certificate{SerialNumber: big.NewInt(4), NotBefore: now, NotAfter: now.Add(time.Hour)}, ca, caKey)
	tlsCfg.Key = &config.SecretRef{File: writeFile(t, dir, "other.pem", otherPEM.key)}
	if _, err := Options(cfg); err == nil {
		t.Error("mismatched key pair accepted")
	}
}

func itoaPort(s *server.Server) string {
	_, port, _ := net.SplitHostPort(s.Addr().String())
	return port
}

// A creds file (user JWT and seed) is accepted from a file or from the environment.
func TestCredsOption(t *testing.T) {
	account, _ := nkeys.CreateAccount()
	accountPub, _ := account.PublicKey()
	user, _ := nkeys.CreateUser()
	userPub, _ := user.PublicKey()
	seed, _ := user.Seed()
	claims := jwt.NewUserClaims(userPub)
	claims.IssuerAccount = accountPub
	token, err := claims.Encode(account)
	if err != nil {
		t.Fatal(err)
	}
	creds, err := jwt.FormatUserConfig(token, seed)
	if err != nil {
		t.Fatal(err)
	}
	file := writeFile(t, t.TempDir(), "user.creds", creds)
	t.Setenv("TEST_CREDS", string(creds))
	for _, ref := range []config.SecretRef{{File: file}, {Env: "TEST_CREDS"}} {
		if _, err := Options(config.NATSConnection{Creds: &ref}); err != nil {
			t.Errorf("%s: %v", ref, err)
		}
	}
}

func newCA(t *testing.T, serial int64, name string) (certPair, *x509.Certificate, *ecdsa.PrivateKey) {
	now := time.Now()
	return issue(t, &x509.Certificate{SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: name},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageCertSign}, nil, nil)
}

func clientCert(t *testing.T, serial int64, ca *x509.Certificate, caKey *ecdsa.PrivateKey) certPair {
	now := time.Now()
	p, _, _ := issue(t, &x509.Certificate{SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: "hookgate"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}, ca, caKey)
	return p
}

// A server refusing the client certificate, and a server certificate the configured CA does not sign, are
// credential errors, not an unreachable broker.
func TestTLSRejectionsAreCredentialErrors(t *testing.T) {
	caPEM, ca, caKey := newCA(t, 1, "test ca")
	otherPEM, other, otherKey := newCA(t, 2, "other ca")
	srvCert := tlsServerCert(t, ca, caKey)
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(caPEM.cert)
	s := testutil.RunServer(t, func(o *server.Options) {
		o.TLS, o.TLSVerify = true, true
		o.TLSConfig = &tls.Config{Certificates: []tls.Certificate{srvCert}, ClientAuth: tls.RequireAndVerifyClientCert,
			ClientCAs: pool, MinVersion: tls.VersionTLS12}
	})
	dir := t.TempDir()
	good, rogue := clientCert(t, 4, ca, caKey), clientCert(t, 5, other, otherKey)
	ref := func(name string, b []byte) *config.SecretRef {
		return &config.SecretRef{File: writeFile(t, dir, name, b)}
	}
	cases := []struct {
		name                  string
		tls                   *config.TLS
		allowTransportFailure bool
	}{
		{
			name:                  "client certificate refused",
			tls:                   &config.TLS{CA: ref("ca.pem", caPEM.cert), Cert: ref("rogue.pem", rogue.cert), Key: ref("rogue.key", rogue.key)},
			allowTransportFailure: true,
		},
		{
			name: "server certificate unknown",
			tls:  &config.TLS{CA: ref("other.pem", otherPEM.cert), Cert: ref("good.pem", good.cert), Key: ref("good.key", good.key)},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := conn([]string{"tls://127.0.0.1:" + itoaPort(s)}, func(c *config.NATSConnection) { c.None = true; c.TLS = tc.tls })
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			failures, sampled := sampleTLSFailures(ctx)
			c, err := Connect("test", cfg, discard, Callbacks{Sampled: sampled})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(c.Close)

			st := nextTLSFailure(t, ctx, failures)
			if !tc.allowTransportFailure {
				var verify *tls.CertificateVerificationError
				var unknown x509.UnknownAuthorityError
				if !errors.As(st.Err, &verify) || !errors.As(verify.Err, &unknown) {
					t.Fatalf("first failure: want server certificate verification with unknown authority, got %v", st.Err)
				}
				assertTLSRejected(t, st)
				return
			}
			retries := 0
			for isTLSStartupTransportFailure(st.Err) {
				assertTLSTransportFailure(t, st)
				retries++
				t.Logf("transport failure before rejection: %v", st.Err)
				st = nextTLSFailure(t, ctx, failures)
			}
			assertTLSCertificateRequired(t, st)
			if retries > 0 {
				t.Logf("recorded rejection after %d transport failure(s)", retries)
			}
		})
	}
}

// TestTLSRejectionAfterTransportFailure scripts the lost-alert path on a single broker address.
func TestTLSRejectionAfterTransportFailure(t *testing.T) {
	caPEM, ca, caKey := newCA(t, 1, "test ca")
	cert := tlsServerCert(t, ca, caKey)
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	cfg := conn([]string{"tls://" + listener.Addr().String()}, func(c *config.NATSConnection) {
		c.None = true
		c.TLS = &config.TLS{CA: &config.SecretRef{File: writeFile(t, t.TempDir(), "ca.pem", caPEM.cert)}}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	deadline, _ := ctx.Deadline()
	if err = listener.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	brokerResult := make(chan error, 1)
	brokerDone := make(chan struct{})
	go func() {
		defer close(brokerDone)
		serveTLSRejectionScript(ctx, listener, cert, deadline, brokerResult)
	}()
	defer func() {
		cancel()
		_ = listener.Close()
		<-brokerDone
	}()

	failures, sampled := sampleTLSFailures(ctx)
	c, err := Connect("test", cfg, discard, Callbacks{Sampled: sampled})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	assertTLSTransportFailure(t, nextTLSFailure(t, ctx, failures))
	// Keep repeated test runs fast while using the normal reconnect path.
	if err := c.ForceReconnect(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-brokerResult:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("scripted broker did not send a rejection")
	}
	assertTLSCertificateRequired(t, nextTLSFailure(t, ctx, failures))
}

func tlsServerCert(t *testing.T, ca *x509.Certificate, caKey *ecdsa.PrivateKey) tls.Certificate {
	t.Helper()
	now := time.Now()
	pem, _, _ := issue(t, &x509.Certificate{SerialNumber: big.NewInt(3), Subject: pkix.Name{CommonName: "nats"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}, ca, caKey)
	cert, err := tls.X509KeyPair(pem.cert, pem.key)
	if err != nil {
		t.Fatal(err)
	}
	return cert
}

func serveTLSRejectionScript(ctx context.Context, listener *net.TCPListener, cert tls.Certificate, deadline time.Time, result chan<- error) {
	first, err := acceptTLSAttempt(listener, cert, tls.NoClientCert, deadline)
	if first != nil {
		defer first.Close()
	}
	if err != nil {
		result <- fmt.Errorf("first TLS handshake: %w", err)
		return
	}
	if err = first.SetLinger(0); err != nil {
		result <- err
		return
	}
	if err = first.Close(); err != nil {
		result <- err
		return
	}

	second, err := acceptTLSAttempt(listener, cert, tls.RequireAnyClientCert, deadline)
	if second != nil {
		defer second.Close()
	}
	if err == nil {
		result <- errors.New("second TLS handshake unexpectedly succeeded")
		return
	}
	if err.Error() != "tls: client didn't provide a certificate" {
		result <- fmt.Errorf("second TLS handshake: expected a missing client certificate: %w", err)
		return
	}
	result <- nil
	// Leave TCP open after the fatal TLS alert so the client can finish its writes and read it.
	<-ctx.Done()
}

func acceptTLSAttempt(listener *net.TCPListener, cert tls.Certificate, auth tls.ClientAuthType, deadline time.Time) (*net.TCPConn, error) {
	raw, err := listener.AcceptTCP()
	if err != nil {
		return nil, err
	}
	if err := raw.SetDeadline(deadline); err != nil {
		return raw, err
	}
	if _, err := io.WriteString(raw, "INFO {\"tls_required\":true}\r\n"); err != nil {
		return raw, err
	}
	tc := &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13, ClientAuth: auth}
	return raw, tls.Server(raw, tc).Handshake()
}

func sampleTLSFailures(ctx context.Context) (<-chan Status, func(Status, Status)) {
	failures := make(chan Status, 16)
	return failures, func(prev, cur Status) {
		// Compare observation identity so periodic samples of the same failure do not count as attempts.
		if cur.Err == nil || (cur.Err == prev.Err && cur.Rejected == prev.Rejected) { //nolint:errorlint // Identity check.
			return
		}
		select {
		case failures <- cur:
		case <-ctx.Done():
		}
	}
}

func nextTLSFailure(t *testing.T, ctx context.Context, failures <-chan Status) Status {
	t.Helper()
	select {
	case st := <-failures:
		return st
	case <-ctx.Done():
		t.Fatal("deadline expired waiting for a TLS failure")
		return Status{}
	}
}

func isTLSStartupTransportFailure(err error) bool {
	return errors.Is(err, io.EOF) || errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE)
}

func assertTLSTransportFailure(t *testing.T, st Status) {
	t.Helper()
	if !isTLSStartupTransportFailure(st.Err) || IsCredentialError(st.Err) || st.Rejected || st.DownSince.IsZero() || st.Connected {
		t.Fatalf("expected a TLS transport failure and an outage clock, got %+v", st)
	}
}

func assertTLSCertificateRequired(t *testing.T, st Status) {
	t.Helper()
	var remote *net.OpError
	if !errors.As(st.Err, &remote) || remote.Op != "remote error" || remote.Err.Error() != "tls: certificate required" {
		t.Fatalf("expected the remote certificate_required alert, got %v", st.Err)
	}
	assertTLSRejected(t, st)
}

func assertTLSRejected(t *testing.T, st Status) {
	t.Helper()
	if !IsCredentialError(st.Err) || !st.Rejected || !st.DownSince.IsZero() || st.Connected {
		t.Fatalf("expected the credential error to set Rejected and clear the outage clock, got %+v", st)
	}
}
