package rest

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
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/0x626f/react/application"
	"github.com/0x626f/react/observability"
	"github.com/gofiber/fiber/v3"
)

func TestServerShutdownDrainsOpenRequests(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	harness := mustCompose(t, Options().WithControllers(
		static("Slow", MethodGet, NewResource("/slow"), func(ctx context.Context, _ IRequest) (IResponse, error) {
			close(started)
			<-release
			return OK("done"), ctx.Err()
		}),
	))
	if err := harness.server.Probe(t.Context()); err != nil {
		t.Fatalf("probe while serving = %v, want nil", err)
	}

	replies := make(chan reply, 1)
	go func() { replies <- harness.call(t, http.MethodGet, "/slow", "") }()
	<-started
	stopped := make(chan error, 1)
	go func() { stopped <- harness.server.Shutdown(t.Context()) }()
	close(release)

	(<-replies).expect(t, http.StatusOK, "done")
	if err := <-stopped; err != nil {
		t.Fatalf("shutdown = %v, want nil", err)
	}
	if err := harness.server.Probe(t.Context()); !errors.Is(err, ErrServer) {
		t.Fatalf("probe after shutdown = %v, want ErrServer", err)
	}
	if err := harness.server.Shutdown(t.Context()); err != nil {
		t.Fatalf("second shutdown = %v, want the first result, nil", err)
	}
}

func TestServerShutdownEndsTheContextOfRequestsThatOutliveTheDrain(t *testing.T) {
	started := make(chan struct{})
	canceled := make(chan error, 1)
	harness := mustCompose(t, Options().WithControllers(
		static("Stuck", MethodGet, NewResource("/stuck"), func(ctx context.Context, _ IRequest) (IResponse, error) {
			close(started)
			<-ctx.Done()
			canceled <- ctx.Err()
			return nil, ctx.Err()
		}),
	))

	go func() {
		request, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+harness.server.Address().String()+"/stuck", nil)
		if response, err := http.DefaultClient.Do(request); err == nil {
			response.Body.Close()
		}
	}()
	<-started
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if err := harness.server.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shutdown = %v, want the drain's deadline", err)
	}
	if err := <-canceled; !errors.Is(err, context.Canceled) {
		t.Fatalf("request context = %v, want canceled", err)
	}
}

func TestServerRunsAndStopsWithTheApplication(t *testing.T) {
	var server *Server
	capture := gioc.FactoryProvider("ServerCapture", gioc.NewFactory(gioc.Inject(ServerToken), gioc.Singleton, func(values gioc.Injections) (*Server, error) {
		server = ResolveServer(values)
		return server, nil
	}), false)
	root := gioc.NewModule("ShopModule").
		Import(application.Register(application.Options().WithContext(t.Context()))).
		Import(observability.Register()).
		Import(gioc.NewModule("ShopConfigModule").Global().Provide(
			ProvideConfig(localConfig()),
			observability.ProvideConfig(observability.Config()),
			application.ProvideConfig(application.Config().WithName("shop")),
		)).
		Import(Register(Options().WithControllers(
			static("Health", MethodGet, NewResource("/health"), func(context.Context, IRequest) (IResponse, error) { return OK("ok"), nil }),
		))).
		Provide(capture)
	process, err := application.Setup(root)
	if err != nil {
		t.Fatalf("setup: %v", err)
	}
	harness := &harness{server: server}
	harness.call(t, http.MethodGet, "/health", "").expect(t, http.StatusOK, "ok")

	if err := process.Shutdown(); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	if err := server.Probe(t.Context()); !errors.Is(err, ErrServer) {
		t.Fatalf("probe after the application ended = %v, want ErrServer", err)
	}
}

func TestServerClosesWithTheApplicationContextWhenShutdownHooksAreDisabled(t *testing.T) {
	var server *Server
	capture := gioc.FactoryProvider("ServerCapture", gioc.NewFactory(gioc.Inject(ServerToken), gioc.Singleton, func(values gioc.Injections) (*Server, error) {
		server = ResolveServer(values)
		return server, nil
	}), false)
	ctx, end := context.WithCancel(t.Context())
	defer end()
	root := gioc.NewModule("ShopModule").
		Import(application.Register(application.Options().WithContext(ctx).WithShutdownHooks(false))).
		Import(observability.Register()).
		Import(gioc.NewModule("ShopConfigModule").Global().Provide(
			ProvideConfig(localConfig()),
			observability.ProvideConfig(observability.Config()),
			application.ProvideConfig(application.Config().WithName("shop")),
		)).
		Import(Register(Options().WithControllers(
			static("Health", MethodGet, NewResource("/health"), func(context.Context, IRequest) (IResponse, error) { return OK("ok"), nil }),
		))).
		Provide(capture)
	if _, err := application.Setup(root); err != nil {
		t.Fatalf("setup: %v", err)
	}
	harness := &harness{server: server}
	harness.call(t, http.MethodGet, "/health", "").expect(t, http.StatusOK, "ok")

	end()
	eventually(t, func() bool { return errors.Is(server.Probe(t.Context()), ErrServer) })
	if connection, err := net.Dial("tcp", server.Address().String()); err == nil {
		connection.Close()
		t.Fatal("the listener accepts connections after the application context ended")
	}
}

func TestServerRoutesListTheHeadRoutesFiberAddsForGetRoutes(t *testing.T) {
	answer := func(context.Context, IRequest) (IResponse, error) { return OK("ok"), nil }
	harness := mustCompose(t, Options().WithControllers(
		static("Users", MethodGet, NewResource("/users/{id}"), answer),
		static("Files", MethodGet, NewResource("/files").WithEndpoint(Endpoint(MethodHead, answer)), answer),
	))

	harness.call(t, http.MethodHead, "/users/1", "").expect(t, http.StatusOK, "")
	want := []Route{
		{Method: http.MethodGet, Path: "/files"},
		{Method: http.MethodHead, Path: "/files"},
		{Method: http.MethodGet, Path: "/users/{id}"},
		{Method: http.MethodHead, Path: "/users/{id}"},
	}
	if routes := harness.server.Routes(); !slices.Equal(routes, want) {
		t.Fatalf("routes = %v, want %v", routes, want)
	}
}

// readUntilClosed reads conn until the server closes it, and fails the test
// when that takes more than five seconds.
func readUntilClosed(t *testing.T, conn net.Conn) {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("set deadline: %v", err)
	}
	if _, err := io.Copy(io.Discard, conn); err != nil {
		if netError, ok := errors.AsType[net.Error](err); ok && netError.Timeout() {
			t.Fatal("the server kept the connection open, want it closed by the timeout")
		}
	}
}

func TestReadTimeoutDisconnectsAClientThatSendsAPartialRequest(t *testing.T) {
	config := localConfig()
	config.ReadTimeout = react.Duration(100 * time.Millisecond)
	harness, err := compose(t, config, Register(nil))
	if err != nil {
		t.Fatalf("compose: %v", err)
	}
	conn, err := net.Dial("tcp", harness.server.Address().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	if _, err := io.WriteString(conn, "GET /ping HTTP/1.1\r\nHost: shop\r\n"); err != nil {
		t.Fatalf("write: %v", err)
	}

	readUntilClosed(t, conn)
}

func TestIdleTimeoutClosesAnIdleKeepAliveConnection(t *testing.T) {
	config := localConfig()
	config.IdleTimeout = react.Duration(100 * time.Millisecond)
	harness, err := compose(t, config, Register(Options().WithControllers(
		static("Ping", MethodGet, NewResource("/ping"), func(context.Context, IRequest) (IResponse, error) { return OK("pong"), nil }),
	)))
	if err != nil {
		t.Fatalf("compose: %v", err)
	}
	conn, err := net.Dial("tcp", harness.server.Address().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	if _, err := io.WriteString(conn, "GET /ping HTTP/1.1\r\nHost: shop\r\n\r\n"); err != nil {
		t.Fatalf("write: %v", err)
	}
	response, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusOK || response.Close {
		t.Fatalf("response = %d, close %v, want 200 on a kept-alive connection", response.StatusCode, response.Close)
	}

	readUntilClosed(t, conn)
}

// selfSigned writes a certificate for 127.0.0.1 and its key into a
// temporary directory and returns their files and a pool that trusts it.
func selfSigned(t *testing.T) (certFile, keyFile string, roots *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "rest test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IPAddresses:  []net.IP{net.IPv4(127, 0, 0, 1)},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	certificate, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse certificate: %v", err)
	}
	privateKey, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatalf("marshal key: %v", err)
	}
	directory := t.TempDir()
	certFile, keyFile = filepath.Join(directory, "server.pem"), filepath.Join(directory, "server.key")
	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatalf("write certificate: %v", err)
	}
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: privateKey}), 0o600); err != nil {
		t.Fatalf("write key: %v", err)
	}
	roots = x509.NewCertPool()
	roots.AddCert(certificate)
	return certFile, keyFile, roots
}

func TestServerServesTLSWithTheConfiguredCertificate(t *testing.T) {
	certFile, keyFile, roots := selfSigned(t)
	config := localConfig()
	config.CertFile, config.KeyFile = certFile, keyFile
	harness, err := compose(t, config, Register(Options().WithControllers(
		static("Ping", MethodGet, NewResource("/ping"), func(context.Context, IRequest) (IResponse, error) { return OK("pong"), nil }),
	)))
	if err != nil {
		t.Fatalf("compose: %v", err)
	}
	transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MaxVersion: tls.VersionTLS11}}
	client := &http.Client{Transport: transport}
	request, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://"+harness.server.Address().String()+"/ping", nil)
	if response, err := client.Do(request); err == nil {
		response.Body.Close()
		t.Fatal("a TLS 1.1 client was served, want TLS 1.2 or later only")
	}

	transport.TLSClientConfig.MaxVersion = 0
	response, err := client.Do(request)
	if err != nil {
		t.Fatalf("GET over TLS: %v", err)
	}
	defer response.Body.Close()
	body, _ := io.ReadAll(response.Body)
	if response.StatusCode != http.StatusOK || string(body) != "pong" || response.TLS == nil {
		t.Fatalf("reply = %d %q over TLS %v, want 200 pong over TLS", response.StatusCode, body, response.TLS != nil)
	}
}

func TestServerFailsToComposeWithAnUnreadableCertificate(t *testing.T) {
	config := localConfig()
	config.CertFile, config.KeyFile = filepath.Join(t.TempDir(), "missing.pem"), filepath.Join(t.TempDir(), "missing.key")
	if _, err := compose(t, config, Register(nil)); !errors.Is(err, ErrServer) {
		t.Fatalf("compose = %v, want ErrServer for a certificate that cannot be read", err)
	}
}

// failingListener fails every Accept with err.
type failingListener struct {
	net.Listener
	err error
}

func (listener *failingListener) Accept() (net.Conn, error) { return nil, listener.err }

func TestServeFailureIsLoggedAndReportedByProbe(t *testing.T) {
	logger := &recordingLogger{}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer listener.Close()
	failure := errors.New("accept failed")
	current := &instance{
		app:      fiber.New(),
		listener: &failingListener{Listener: listener, err: failure},
		logger:   logger,
		ctx:      t.Context(),
		served:   make(chan struct{}),
	}
	server := &Server{current: current}

	current.serve()

	if logged := logger.logged(); len(logged) != 1 || !strings.Contains(logged[0], "stopped serving: accept failed") {
		t.Fatalf("logged %q, want the serve failure", logged)
	}
	if err := server.Probe(t.Context()); !errors.Is(err, ErrServer) || !errors.Is(err, failure) {
		t.Fatalf("probe = %v, want ErrServer with the failure", err)
	}
}
