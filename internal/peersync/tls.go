package peersync

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"
)

// LoadTLS builds the mutual TLS configuration of the peer listener and of the
// requests to it from one certificate and key — every pod presents the same
// kind of certificate as server and as client — and the CA that issued the
// peers' certificates.
//
// The certificate and key are read again when their files change, checked at
// most every certReloadInterval, so a rotation by cert-manager takes effect
// without a restart. The CA is read once.
func LoadTLS(certFile, keyFile, caFile string) (server, client *tls.Config, err error) {
	if certFile == "" || keyFile == "" || caFile == "" {
		return nil, nil, errors.New("peersync: a certificate, its key and a CA are all required")
	}
	pem, err := os.ReadFile(caFile)
	if err != nil {
		return nil, nil, fmt.Errorf("peersync: reading the CA: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, nil, errors.New("peersync: the CA file holds no certificate")
	}
	source := &certSource{certFile: certFile, keyFile: keyFile}
	if _, err := source.get(); err != nil {
		return nil, nil, err
	}
	server = &tls.Config{
		MinVersion: tls.VersionTLS13,
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			return source.get()
		},
		ClientAuth: tls.RequireAndVerifyClientCert,
		ClientCAs:  pool,
	}
	client = &tls.Config{
		MinVersion: tls.VersionTLS13,
		RootCAs:    pool,
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			return source.get()
		},
	}
	return server, client, nil
}

const certReloadInterval = 30 * time.Second

type certSource struct {
	certFile, keyFile string

	mu      sync.Mutex
	cert    *tls.Certificate
	modTime time.Time
	checked time.Time
}

func (c *certSource) get() (*tls.Certificate, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cert != nil && time.Since(c.checked) < certReloadInterval {
		return c.cert, nil
	}
	c.checked = time.Now()
	info, err := os.Stat(c.certFile)
	if err != nil {
		if c.cert != nil {
			return c.cert, nil
		}
		return nil, fmt.Errorf("peersync: reading the certificate: %w", err)
	}
	if c.cert != nil && info.ModTime().Equal(c.modTime) {
		return c.cert, nil
	}
	cert, err := tls.LoadX509KeyPair(c.certFile, c.keyFile)
	if err != nil {
		if c.cert != nil {
			// Halfway through a rotation, most likely: keep the one that
			// worked and try again later.
			return c.cert, nil
		}
		return nil, fmt.Errorf("peersync: loading the certificate: %w", err)
	}
	c.cert, c.modTime = &cert, info.ModTime()
	return c.cert, nil
}
