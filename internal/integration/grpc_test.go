package integration_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	_ "google.golang.org/grpc/encoding/gzip"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"tkalus.dev/paperstraw/internal/client"
	"tkalus.dev/paperstraw/internal/server"
)

const testSeed = "test-seed"
const oversizedMetadata = 64<<10 + 1

func TestGRPCForwardsBodyAndTrailers(t *testing.T) {
	t.Parallel()

	origin := httptest.NewUnstartedServer(http.HandlerFunc(echoGRPC))
	origin.Config.Protocols = new(http.Protocols)
	origin.Config.Protocols.SetUnencryptedHTTP2(true)

	origin.Start()
	defer origin.Close()

	public := httptest.NewUnstartedServer(nil)
	address := "http://" + public.Listener.Addr().String()

	var serverConfig server.Config

	serverConfig.PublicURL, serverConfig.AuthSeed = address, testSeed
	serverConfig.RequestTimeout = 20 * time.Millisecond
	tunnelServer, err := server.New(serverConfig)
	require.NoError(t, err)

	public.Config.Handler = tunnelServer.Handler()
	public.Config.Protocols = new(http.Protocols)
	public.Config.Protocols.SetHTTP1(true)
	public.Config.Protocols.SetUnencryptedHTTP2(true)

	public.Start()
	defer public.Close()

	clientConfig := clientConfigFor(address, origin.URL, nil, nil)
	clientConfig.PreserveHost = true
	tunnelClient, err := client.New(clientConfig)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	tunnelCtx, stopTunnel := context.WithCancel(ctx)
	defer stopTunnel()

	go func() { _ = tunnelClient.Run(tunnelCtx) }()

	httpClient := h2Client()

	response := waitForGRPCEcho(ctx, t, httpClient, address)
	defer func() { _ = response.Body.Close() }()

	body, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	require.Equal(t, "payload", string(body))
	require.Equal(t, "request-value", response.Header.Get("Example-Request-Trailer"))
	require.Equal(t, "0", response.Trailer.Get("Grpc-Status"))
	require.Equal(t, public.Listener.Addr().String(), response.Header.Get("Example-Request-Host"))
	verifyMismatchedGRPCHost(ctx, t, httpClient, address)
}

func verifyMismatchedGRPCHost(ctx context.Context, t *testing.T, httpClient *http.Client, address string) {
	t.Helper()

	request, err := http.NewRequestWithContext(ctx, http.MethodPost, address+"/example.Service/Call", http.NoBody)
	require.NoError(t, err)

	request.Host = "wrong.example"
	request.Header.Set("Content-Type", "application/grpc")
	response, err := httpClient.Do(request)
	require.NoError(t, err)

	defer func() { _ = response.Body.Close() }()

	require.Equal(t, 2, response.ProtoMajor)
	require.Equal(t, http.StatusMisdirectedRequest, response.StatusCode)
}

func waitForGRPCEcho(ctx context.Context, t *testing.T, httpClient *http.Client, address string) *http.Response {
	t.Helper()

	var response *http.Response

	require.Eventually(t, func() bool {
		request, requestErr := http.NewRequestWithContext(ctx, http.MethodPost, address+"/example.Service/Call",
			bytes.NewReader([]byte("payload")))
		if requestErr != nil {
			return false
		}

		request.Header.Set("Content-Type", "application/grpc")
		request.Trailer = http.Header{"Example-Trailer": {"request-value"}}

		result, requestErr := httpClient.Do(request)
		if requestErr != nil {
			return false
		}

		defer func() { _ = result.Body.Close() }()

		if result.Header.Get("Grpc-Status") != "" {
			return false
		}

		body, readErr := io.ReadAll(result.Body)
		if readErr != nil {
			return false
		}

		result.Body = io.NopCloser(bytes.NewReader(body))
		response = result

		return true
	}, 3*time.Second, 20*time.Millisecond)

	return response
}

func h2Client() *http.Client {
	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)

	transport := new(http.Transport)
	transport.Protocols = protocols
	httpClient := new(http.Client)
	httpClient.Transport, httpClient.Timeout = transport, 3*time.Second

	return httpClient
}

func echoGRPC(response http.ResponseWriter, request *http.Request) {
	body, err := io.ReadAll(request.Body)
	if err != nil {
		return
	}

	response.Header().Set("Content-Type", "application/grpc")
	response.Header().Set("Trailer", "Grpc-Status")
	response.Header().Set("Example-Request-Trailer", request.Trailer.Get("Example-Trailer"))
	response.Header().Set("Example-Request-Host", request.Host)
	_, _ = response.Write(body)
	response.Header().Set("Grpc-Status", "0")
}

func TestGRPCRejectsUntrustedOriginCertificate(t *testing.T) {
	t.Parallel()

	origin := httptest.NewUnstartedServer(http.HandlerFunc(func(response http.ResponseWriter, _ *http.Request) {
		response.Header().Set("Content-Type", "application/grpc")
		response.Header().Set("Grpc-Status", "0")
	}))
	origin.EnableHTTP2 = true

	origin.StartTLS()
	defer origin.Close()

	public := httptest.NewUnstartedServer(nil)
	address := "http://" + public.Listener.Addr().String()
	tunnelServer, err := server.New(serverConfig(address, 0))
	require.NoError(t, err)

	public.Config.Handler = tunnelServer.Handler()
	public.Config.Protocols = new(http.Protocols)
	public.Config.Protocols.SetHTTP1(true)
	public.Config.Protocols.SetUnencryptedHTTP2(true)

	public.Start()
	defer public.Close()

	tunnelClient, err := client.New(clientConfigFor(address, origin.URL, nil, nil))
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() { _ = tunnelClient.Run(ctx) }()

	waitForBadGateway(ctx, t, address)

	conn, err := grpc.NewClient(public.Listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)

	defer func() { _ = conn.Close() }()

	healthClient := grpc_health_v1.NewHealthClient(conn)

	require.Eventually(t, func() bool {
		callCtx, callCancel := context.WithTimeout(ctx, time.Second)
		defer callCancel()

		_, callErr := healthClient.Check(callCtx, new(grpc_health_v1.HealthCheckRequest))

		return status.Code(callErr) == codes.Unavailable
	}, 3*time.Second, 20*time.Millisecond)
}

func waitForBadGateway(ctx context.Context, t *testing.T, address string) {
	t.Helper()

	require.Eventually(t, func() bool {
		request, requestErr := http.NewRequestWithContext(ctx, http.MethodGet, address+"/", nil)
		if requestErr != nil {
			return false
		}

		response, requestErr := http.DefaultClient.Do(request)
		if requestErr != nil {
			return false
		}

		defer func() { _ = response.Body.Close() }()

		return response.StatusCode == http.StatusBadGateway
	}, 3*time.Second, 20*time.Millisecond)
}

func TestGRPCVerifiedTLSOrigin(t *testing.T) {
	t.Parallel()

	originGRPC := grpc.NewServer()
	grpc_health_v1.RegisterHealthServer(originGRPC, health.NewServer())
	origin := httptest.NewUnstartedServer(originGRPC)
	origin.EnableHTTP2 = true
	origin.StartTLS()

	defer origin.Close()
	defer originGRPC.Stop()

	public := httptest.NewUnstartedServer(nil)
	address := "http://" + public.Listener.Addr().String()
	tunnelServer, err := server.New(serverConfig(address, 0))
	require.NoError(t, err)

	public.Config.Handler = tunnelServer.Handler()
	public.Config.Protocols = new(http.Protocols)
	public.Config.Protocols.SetHTTP1(true)
	public.Config.Protocols.SetUnencryptedHTTP2(true)

	public.Start()
	defer public.Close()

	roots := x509.NewCertPool()
	roots.AddCert(origin.Certificate())
	tunnelClient, err := client.New(clientConfigFor(address, origin.URL, roots, nil))
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() { _ = tunnelClient.Run(ctx) }()

	conn, err := grpc.NewClient(public.Listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)

	defer func() { _ = conn.Close() }()

	healthClient := grpc_health_v1.NewHealthClient(conn)

	require.Eventually(t, func() bool {
		callCtx, callCancel := context.WithTimeout(ctx, time.Second)
		defer callCancel()

		response, callErr := healthClient.Check(callCtx, new(grpc_health_v1.HealthCheckRequest))

		return callErr == nil && response.GetStatus() == grpc_health_v1.HealthCheckResponse_SERVING
	}, 5*time.Second, 50*time.Millisecond)

	request, err := http.NewRequestWithContext(ctx, http.MethodGet, address+"/readyz", nil)
	require.NoError(t, err)
	response, err := http.DefaultClient.Do(request)
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	require.Equal(t, http.StatusOK, response.StatusCode)
}

func TestGRPCThroughReverseProxy(t *testing.T) {
	t.Parallel()

	originListener, err := new(net.ListenConfig).Listen(context.Background(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	origin := grpc.NewServer()

	grpc_health_v1.RegisterHealthServer(origin, health.NewServer())
	go func() { _ = origin.Serve(originListener) }()

	defer origin.Stop()

	backend := httptest.NewUnstartedServer(nil)
	backendURL, err := url.Parse("http://" + backend.Listener.Addr().String())
	require.NoError(t, err)

	front := reverseProxy(backendURL)
	publicURL := "https://" + front.Listener.Addr().String()
	tunnelServer, err := server.New(serverConfig(publicURL, 0))
	require.NoError(t, err)

	backend.Config.Handler = tunnelServer.Handler()
	backend.Config.Protocols = new(http.Protocols)
	backend.Config.Protocols.SetHTTP1(true)
	backend.Config.Protocols.SetUnencryptedHTTP2(true)

	backend.Start()
	defer backend.Close()

	front.EnableHTTP2 = true

	front.StartTLS()
	defer front.Close()

	upstream := "http://" + originListener.Addr().String()
	tunnelClient, err := client.New(clientConfigFor(publicURL, upstream, nil, front.Client()))
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() { _ = tunnelClient.Run(ctx) }()

	conn, err := grpc.NewClient(front.Listener.Addr().String(),
		grpc.WithTransportCredentials(credentials.NewTLS(frontTLSConfig(front))))
	require.NoError(t, err)

	defer func() { _ = conn.Close() }()

	healthClient := grpc_health_v1.NewHealthClient(conn)

	require.Eventually(t, func() bool {
		callCtx, callCancel := context.WithTimeout(ctx, time.Second)
		defer callCancel()

		response, callErr := healthClient.Check(callCtx, new(grpc_health_v1.HealthCheckRequest))

		return callErr == nil && response.GetStatus() == grpc_health_v1.HealthCheckResponse_SERVING
	}, 5*time.Second, 50*time.Millisecond)
}

func TestGRPCThroughServerRunH2C(t *testing.T) {
	t.Parallel()
	origin, _, _ := startTestOrigin(t)
	reservation, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	address := reservation.Addr().String()
	require.NoError(t, reservation.Close())

	config := serverConfig("http://"+address, 0)
	config.Listen = address
	tunnelServer, err := server.New(config)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	serverDone := make(chan error, 1)

	go func() { serverDone <- tunnelServer.Run(ctx) }()

	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-serverDone)
	})

	tunnelClient, err := client.New(clientConfigFor("http://"+address, "http://"+origin.Addr().String(), nil, nil))
	require.NoError(t, err)

	go func() { _ = tunnelClient.Run(ctx) }()

	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })

	healthClient := grpc_health_v1.NewHealthClient(conn)

	require.Eventually(t, func() bool {
		callCtx, callCancel := context.WithTimeout(ctx, time.Second)
		defer callCancel()

		response, callErr := healthClient.Check(callCtx, new(grpc_health_v1.HealthCheckRequest))

		return callErr == nil && response.GetStatus() == grpc_health_v1.HealthCheckResponse_SERVING
	}, 5*time.Second, 50*time.Millisecond)
}

func frontTLSConfig(front *httptest.Server) *tls.Config {
	roots := x509.NewCertPool()
	roots.AddCert(front.Certificate())

	tlsConfig := new(tls.Config)
	tlsConfig.RootCAs, tlsConfig.MinVersion = roots, tls.VersionTLS12

	return tlsConfig
}

func reverseProxy(backendURL *url.URL) *httptest.Server {
	ordinaryProxy := httputil.NewSingleHostReverseProxy(backendURL)
	grpcProxy := httputil.NewSingleHostReverseProxy(backendURL)
	h2Protocols := new(http.Protocols)
	h2Protocols.SetUnencryptedHTTP2(true)

	transport := new(http.Transport)
	transport.Protocols = h2Protocols
	grpcProxy.Transport = transport

	return httptest.NewUnstartedServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		if request.Header.Get("Content-Type") == "application/grpc" {
			grpcProxy.ServeHTTP(response, request)

			return
		}

		ordinaryProxy.ServeHTTP(response, request)
	}))
}

func TestGRPCStandardClientUnary(t *testing.T) {
	t.Parallel()
	listener, cancelled, invocations := startTestOrigin(t)

	public := httptest.NewUnstartedServer(nil)
	address := "http://" + public.Listener.Addr().String()
	config := serverConfig(address, 16)
	// Session creation sends "{}", so the buffered request limit cannot be below two bytes.
	config.MaxRequestBodyBytes, config.MaxResponseBodyBytes = 2, 1
	config.RequestTimeout = 20 * time.Millisecond
	tunnelServer, err := server.New(config)
	require.NoError(t, err)

	public.Config.Handler = tunnelServer.Handler()
	public.Config.Protocols = new(http.Protocols)
	public.Config.Protocols.SetHTTP1(true)
	public.Config.Protocols.SetUnencryptedHTTP2(true)

	public.Start()
	defer public.Close()

	clientConfig := clientConfigFor(address, "http://"+listener.Addr().String(), nil, nil)
	clientConfig.RequestTimeout = 20 * time.Millisecond
	clientConfig.MaxResponseBodyBytes = 1
	tunnelClient, err := client.New(clientConfig)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	tunnelCtx, stopTunnel := context.WithCancel(ctx)
	defer stopTunnel()

	go func() { _ = tunnelClient.Run(tunnelCtx) }()

	conn, err := grpc.NewClient(public.Listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)

	defer func() { _ = conn.Close() }()

	healthClient := grpc_health_v1.NewHealthClient(conn)

	require.Eventually(t, func() bool {
		callCtx, callCancel := context.WithTimeout(ctx, time.Second)
		defer callCancel()

		response, callErr := healthClient.Check(callCtx, new(grpc_health_v1.HealthCheckRequest))

		return callErr == nil && response.GetStatus() == grpc_health_v1.HealthCheckResponse_SERVING
	}, 5*time.Second, 50*time.Millisecond)

	verifyConcurrentCalls(ctx, t, healthClient)

	testClient := grpc_testing.NewTestServiceClient(conn)
	verifyRPCs(ctx, t, testClient)
	verifyOversizedResponse(ctx, t, testClient)
	verifyOversizedRequestTrailers(ctx, t, testClient, address)
	verifyCancellation(ctx, t, testClient, cancelled)
	verifyStreamLimit(ctx, t, testClient, healthClient)
	verifyReconnect(ctx, t, testClient, healthClient, tunnelClient, stopTunnel, invocations)
}

func startTestOrigin(t *testing.T) (net.Listener, <-chan struct{}, *atomic.Int64) {
	t.Helper()

	listener, err := new(net.ListenConfig).Listen(context.Background(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	origin := grpc.NewServer()
	grpc_health_v1.RegisterHealthServer(origin, health.NewServer())

	cancelled := make(chan struct{}, 1)

	var service testService

	service.cancelled = cancelled
	service.invocations = new(atomic.Int64)

	grpc_testing.RegisterTestServiceServer(origin, service)
	go func() { _ = origin.Serve(listener) }()

	t.Cleanup(origin.Stop)

	return listener, cancelled, service.invocations
}

func verifyStreamLimit(
	ctx context.Context, t *testing.T, testClient grpc_testing.TestServiceClient, healthClient grpc_health_v1.HealthClient,
) {
	t.Helper()

	type bidiClient = grpc.BidiStreamingClient[
		grpc_testing.StreamingOutputCallRequest, grpc_testing.StreamingOutputCallResponse,
	]

	streams := make([]bidiClient, 0, 16)

	for range 16 {
		stream, err := testClient.FullDuplexCall(ctx)
		require.NoError(t, err)
		require.NoError(t, stream.Send(new(grpc_testing.StreamingOutputCallRequest)))
		_, err = stream.Recv()
		require.NoError(t, err)

		streams = append(streams, stream)
	}

	_, err := healthClient.Check(ctx, new(grpc_health_v1.HealthCheckRequest))
	require.Equal(t, codes.ResourceExhausted, status.Code(err))

	for _, stream := range streams {
		require.NoError(t, stream.CloseSend())
		_, err = stream.Recv()
		require.ErrorIs(t, err, io.EOF)
	}

	require.Eventually(t, func() bool {
		_, callErr := healthClient.Check(ctx, new(grpc_health_v1.HealthCheckRequest))

		return callErr == nil
	}, time.Second, 10*time.Millisecond)
}

func verifyConcurrentCalls(ctx context.Context, t *testing.T, healthClient grpc_health_v1.HealthClient) {
	t.Helper()

	errorsFound := make(chan error, 16)

	for range 16 {
		go func() {
			_, callErr := healthClient.Check(ctx, new(grpc_health_v1.HealthCheckRequest))
			errorsFound <- callErr
		}()
	}

	for range 16 {
		require.NoError(t, <-errorsFound)
	}
}

func verifyRPCs(ctx context.Context, t *testing.T, testClient grpc_testing.TestServiceClient) {
	t.Helper()

	callCtx, callCancel := context.WithTimeout(ctx, 5*time.Second)
	defer callCancel()

	verifyUnary(callCtx, t, testClient)

	download, err := testClient.StreamingOutputCall(callCtx, new(grpc_testing.StreamingOutputCallRequest))
	require.NoError(t, err)
	_, err = download.Recv()
	require.NoError(t, err)
	_, err = download.Recv()
	require.NoError(t, err)
	_, err = download.Recv()
	require.ErrorIs(t, err, io.EOF)

	upload, err := testClient.StreamingInputCall(callCtx)
	require.NoError(t, err)
	require.NoError(t, upload.Send(new(grpc_testing.StreamingInputCallRequest)))
	require.NoError(t, upload.Send(new(grpc_testing.StreamingInputCallRequest)))
	uploaded, err := upload.CloseAndRecv()
	require.NoError(t, err)
	require.Equal(t, int32(2), uploaded.GetAggregatedPayloadSize())

	bidi, err := testClient.FullDuplexCall(callCtx, grpc.UseCompressor("gzip"))
	require.NoError(t, err)

	payload := new(grpc_testing.Payload)
	payload.Body = make([]byte, 256<<10)
	first := new(grpc_testing.StreamingOutputCallRequest)
	first.Payload = payload
	require.NoError(t, bidi.Send(first))
	echoed, err := bidi.Recv()
	require.NoError(t, err)
	require.Equal(t, payload.GetBody(), echoed.GetPayload().GetBody())
	time.Sleep(50 * time.Millisecond)
	require.NoError(t, bidi.Send(new(grpc_testing.StreamingOutputCallRequest)))
	_, err = bidi.Recv()
	require.NoError(t, err)
	require.NoError(t, bidi.CloseSend())
	_, err = bidi.Recv()
	require.ErrorIs(t, err, io.EOF)
	require.Equal(t, []string{"finished"}, bidi.Trailer().Get("example-trailer"))
}

func verifyUnary(ctx context.Context, t *testing.T, testClient grpc_testing.TestServiceClient) {
	t.Helper()

	metadataCtx := metadata.NewOutgoingContext(ctx, metadata.Pairs("example-bin", "\x00\xff"))

	var headers, trailers metadata.MD

	_, err := testClient.UnaryCall(
		metadataCtx, new(grpc_testing.SimpleRequest), grpc.Header(&headers), grpc.Trailer(&trailers),
		grpc.UseCompressor("gzip"),
	)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	require.Equal(t, []string{"response"}, headers.Get("example-header"))
	require.Equal(t, []string{"details"}, trailers.Get("example-trailer"))

	parsed, ok := status.FromError(err)
	require.True(t, ok)
	require.Len(t, parsed.Details(), 1)
	detail, ok := parsed.Details()[0].(*grpc_testing.SimpleResponse)
	require.True(t, ok)
	require.Equal(t, []byte("expected denial"), detail.GetPayload().GetBody())
}

func verifyOversizedResponse(ctx context.Context, t *testing.T, testClient grpc_testing.TestServiceClient) {
	t.Helper()

	callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	live, err := testClient.FullDuplexCall(callCtx)
	require.NoError(t, err)
	require.NoError(t, live.Send(new(grpc_testing.StreamingOutputCallRequest)))
	_, err = live.Recv()
	require.NoError(t, err)

	oversizedCtx := metadata.NewOutgoingContext(callCtx, metadata.Pairs("oversized-response", "yes"))
	oversized, err := testClient.StreamingOutputCall(oversizedCtx, new(grpc_testing.StreamingOutputCallRequest))
	require.NoError(t, err)
	_, err = oversized.Recv()
	require.Equal(t, codes.ResourceExhausted, status.Code(err))
	require.NoError(t, live.Send(new(grpc_testing.StreamingOutputCallRequest)))
	_, err = live.Recv()
	require.NoError(t, err)
	require.NoError(t, live.CloseSend())
	_, err = live.Recv()
	require.ErrorIs(t, err, io.EOF)
}

func verifyOversizedRequestTrailers(
	ctx context.Context, t *testing.T, testClient grpc_testing.TestServiceClient, address string,
) {
	t.Helper()

	callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	live, err := testClient.FullDuplexCall(callCtx)
	require.NoError(t, err)
	require.NoError(t, live.Send(new(grpc_testing.StreamingOutputCallRequest)))
	_, err = live.Recv()
	require.NoError(t, err)

	request, err := http.NewRequestWithContext(callCtx, http.MethodPost,
		address+"/grpc.testing.TestService/FullDuplexCall", bytes.NewReader([]byte{0, 0, 0, 0, 0}))
	require.NoError(t, err)
	request.Header.Set("Content-Type", "application/grpc")
	request.Trailer = http.Header{"Oversized-Trailer": {strings.Repeat("x", oversizedMetadata)}}
	response, err := h2Client().Do(request)
	require.NoError(t, err)

	defer func() { _ = response.Body.Close() }()

	_, err = io.Copy(io.Discard, response.Body)
	require.NoError(t, err)

	grpcStatus := response.Trailer.Get("Grpc-Status")
	if grpcStatus == "" {
		grpcStatus = response.Header.Get("Grpc-Status")
	}

	require.Equal(t, "8", grpcStatus)

	require.NoError(t, live.Send(new(grpc_testing.StreamingOutputCallRequest)))
	_, err = live.Recv()
	require.NoError(t, err)
	require.NoError(t, live.CloseSend())
	_, err = live.Recv()
	require.ErrorIs(t, err, io.EOF)
}

func verifyCancellation(
	ctx context.Context, t *testing.T, testClient grpc_testing.TestServiceClient, cancelled <-chan struct{},
) {
	t.Helper()

	cancelCtx, cancelCall := context.WithCancel(ctx)
	cancelledCall, err := testClient.FullDuplexCall(cancelCtx)
	require.NoError(t, err)
	require.NoError(t, cancelledCall.Send(new(grpc_testing.StreamingOutputCallRequest)))
	_, err = cancelledCall.Recv()
	require.NoError(t, err)
	cancelCall()

	select {
	case <-cancelled:
	case <-time.After(3 * time.Second):
		t.Fatal("origin did not observe cancellation")
	}

	deadlineCtx, deadlineCancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer deadlineCancel()

	deadlineCall, err := testClient.FullDuplexCall(deadlineCtx)
	require.NoError(t, err)
	require.NoError(t, deadlineCall.Send(new(grpc_testing.StreamingOutputCallRequest)))
	_, err = deadlineCall.Recv()
	require.NoError(t, err)
	_, err = deadlineCall.Recv()
	require.Equal(t, codes.DeadlineExceeded, status.Code(err))
}

func verifyReconnect(
	ctx context.Context, t *testing.T, testClient grpc_testing.TestServiceClient, healthClient grpc_health_v1.HealthClient,
	tunnelClient *client.Client, stopTunnel context.CancelFunc, invocations *atomic.Int64,
) {
	t.Helper()

	before := invocations.Load()
	interrupted, err := testClient.FullDuplexCall(ctx)
	require.NoError(t, err)
	require.NoError(t, interrupted.Send(new(grpc_testing.StreamingOutputCallRequest)))
	_, err = interrupted.Recv()
	require.NoError(t, err)
	stopTunnel()

	_, err = interrupted.Recv()
	require.Equal(t, codes.Unavailable, status.Code(err))

	reconnectCtx, stopReconnect := context.WithCancel(ctx)
	defer stopReconnect()

	go func() { _ = tunnelClient.Run(reconnectCtx) }()

	require.Eventually(t, func() bool {
		attemptCtx, attemptCancel := context.WithTimeout(ctx, time.Second)
		defer attemptCancel()

		_, callErr := healthClient.Check(attemptCtx, new(grpc_health_v1.HealthCheckRequest))

		return callErr == nil
	}, 5*time.Second, 50*time.Millisecond)
	require.Equal(t, before+1, invocations.Load(), "interrupted RPC must not be replayed")
}

func (testService) UnaryCall(
	ctx context.Context, _ *grpc_testing.SimpleRequest,
) (*grpc_testing.SimpleResponse, error) {
	incoming, ok := metadata.FromIncomingContext(ctx)
	if !ok || len(incoming.Get("example-bin")) != 1 || incoming.Get("example-bin")[0] != "\x00\xff" {
		return nil, fmt.Errorf("validate metadata: %w", status.Error(codes.InvalidArgument, "missing metadata"))
	}

	err := grpc.SendHeader(ctx, metadata.Pairs("example-header", "response"))
	if err != nil {
		return nil, fmt.Errorf("send header: %w", err)
	}

	err = grpc.SetTrailer(ctx, metadata.Pairs("example-trailer", "details"))
	if err != nil {
		return nil, fmt.Errorf("set trailer: %w", err)
	}

	detail := new(grpc_testing.SimpleResponse)
	detail.Payload = new(grpc_testing.Payload)
	detail.Payload.Body = []byte("expected denial")

	detailed, err := status.New(codes.PermissionDenied, "denied").WithDetails(detail)
	if err != nil {
		return nil, fmt.Errorf("create status details: %w", err)
	}

	return nil, fmt.Errorf("test status: %w", detailed.Err())
}

type testService struct {
	grpc_testing.UnimplementedTestServiceServer

	cancelled   chan struct{}
	invocations *atomic.Int64
}

func (testService) StreamingOutputCall(
	_ *grpc_testing.StreamingOutputCallRequest,
	stream grpc.ServerStreamingServer[grpc_testing.StreamingOutputCallResponse],
) error {
	incoming, _ := metadata.FromIncomingContext(stream.Context())
	if len(incoming.Get("oversized-response")) > 0 {
		err := stream.SendHeader(metadata.Pairs("oversized", strings.Repeat("x", oversizedMetadata)))
		if err != nil {
			return fmt.Errorf("send oversized header: %w", err)
		}
	}

	for range 2 {
		err := stream.Send(new(grpc_testing.StreamingOutputCallResponse))
		if err != nil {
			return fmt.Errorf("send response: %w", err)
		}
	}

	return nil
}

func (testService) StreamingInputCall(
	stream grpc.ClientStreamingServer[grpc_testing.StreamingInputCallRequest, grpc_testing.StreamingInputCallResponse],
) error {
	var count int32

	for {
		_, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			err = stream.SendAndClose(&grpc_testing.StreamingInputCallResponse{AggregatedPayloadSize: count})
			if err != nil {
				return fmt.Errorf("send final response: %w", err)
			}

			return nil
		}

		if err != nil {
			return fmt.Errorf("receive request: %w", err)
		}

		count++
	}
}

func (s testService) FullDuplexCall(
	stream grpc.BidiStreamingServer[grpc_testing.StreamingOutputCallRequest, grpc_testing.StreamingOutputCallResponse],
) error {
	s.invocations.Add(1)

	for {
		request, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			stream.SetTrailer(metadata.Pairs("example-trailer", "finished"))

			return nil
		}

		if err != nil {
			select {
			case s.cancelled <- struct{}{}:
			default:
			}

			return fmt.Errorf("receive request: %w", err)
		}

		response := new(grpc_testing.StreamingOutputCallResponse)
		response.Payload = request.GetPayload()

		err = stream.Send(response)
		if err != nil {
			return fmt.Errorf("send response: %w", err)
		}
	}
}

func serverConfig(address string, maxStreams int) server.Config {
	var config server.Config

	config.PublicURL, config.AuthSeed, config.GRPCMaxStreams = address, testSeed, maxStreams

	return config
}

func clientConfigFor(address, upstream string, roots *x509.CertPool, httpClient *http.Client) client.Config {
	var config client.Config

	config.Server, config.UpstreamURL, config.AuthSeed = address, upstream, testSeed
	config.GRPCRootCAs, config.HTTPClient = roots, httpClient

	return config
}
