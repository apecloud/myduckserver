// Package plugin configures MyDuck's MySQL authentication listener.
package plugin

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"net"
	"time"

	"github.com/dolthub/go-mysql-server/server"
	"github.com/dolthub/vitess/go/mysql"
)

// NewListener advertises SHA-2 before the client has sent a username. GMS
// still selects and verifies the account, including its host and TLS policy.
func NewListener(cfg server.Config, lc mysql.ListenerConfig, events server.ServerEventListener) (server.ProtocolListener, error) {
	methods := lc.AuthServer.AuthMethods()
	auth := make(authServer, 0, len(methods)+1)
	for _, method := range methods {
		if method.Name() == mysql.MysqlNativePassword {
			native := nativeCredentials{method}
			auth = append(auth, nativeSHA2{mysql.NewSha2CachingAuthMethod(native, native, nil), method})
		}
		auth = append(auth, method)
	}
	lc.AuthServer = auth

	return server.MySQLProtocolListenerFactory(cfg, lc, events)
}

// TLSConfig supplies the secure transport required by Vitess for SHA-2 full
// authentication. A configured key pair supports clients verifying the server.
// Otherwise, like MySQL's default setup, offer a self-signed certificate.
func TLSConfig(certFile, keyFile string) (*tls.Config, error) {
	var cert tls.Certificate
	var err error
	if certFile == "" && keyFile == "" {
		cert, err = listenerCertificate()
	} else {
		cert, err = tls.LoadX509KeyPair(certFile, keyFile)
	}
	if err != nil {
		return nil, err
	}
	return &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{cert}}, nil
}

func listenerCertificate() (tls.Certificate, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, err
	}
	now := time.Now()
	cert := &x509.Certificate{
		Subject:     pkix.Name{CommonName: "MyDuck Server"},
		NotBefore:   now.Add(-time.Minute),
		NotAfter:    now.AddDate(10, 0, 0),
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, &key.PublicKey, key)
	if err != nil {
		return tls.Certificate{}, err
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, nil
}

type authServer []mysql.AuthMethod

func (a authServer) AuthMethods() []mysql.AuthMethod { return a }
func (a authServer) DefaultAuthMethodDescription() mysql.AuthMethodDescription {
	return mysql.CachingSha2Password
}

// Use Vitess's SHA-2 exchange for existing native-password accounts on TLS.
// Clients without TLS can still negotiate GMS's original native method.
type nativeSHA2 struct {
	mysql.AuthMethod
	native mysql.AuthMethod
}

func (m nativeSHA2) HandleUser(conn *mysql.Conn, user string) bool {
	_, secure := conn.Conn.(*tls.Conn)
	return secure && m.native.HandleUser(conn, user)
}

type nativeCredentials struct{ native mysql.AuthMethod }

func (n nativeCredentials) UserEntryWithCacheHash(conn *mysql.Conn, salt []byte, user string, response []byte, addr net.Addr) (mysql.Getter, mysql.CacheState, error) {
	if len(response) != 0 && !(len(response) == 1 && response[0] == 0) {
		return nil, mysql.AuthNeedMoreData, nil
	}
	// Only GMS can decide whether the account actually has an empty password.
	entry, err := n.native.HandleAuthPluginData(conn, user, append(salt, 0), nil, addr)
	if err != nil {
		return nil, mysql.AuthRejected, err
	}
	return entry, mysql.AuthAccepted, nil
}

func (n nativeCredentials) UserEntryWithPassword(conn *mysql.Conn, user, password string, addr net.Addr) (mysql.Getter, error) {
	salt, err := n.native.AuthPluginData()
	if err != nil {
		return nil, err
	}
	response := mysql.ScrambleMysqlNativePassword(salt[:len(salt)-1], []byte(password))
	return n.native.HandleAuthPluginData(conn, user, salt, response, addr)
}
