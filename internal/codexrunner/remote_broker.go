package codexrunner

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

const RemoteBrokerAuthTokenEnv = "CXP_CODEX_REMOTE_AUTH_TOKEN"

// RemoteBroker exposes one original Codex app-server stdio transport as a
// loopback WebSocket endpoint for the original Codex TUI. In manual mode all
// server requests remain byte-transparent so the official TUI is the reviewer;
// automatic mode resolves supported approval requests locally.
type RemoteBroker struct {
	transport AppServerLineTransport
	handler   AppServerServerRequestHandler
	listener  net.Listener
	server    *http.Server
	url       string
	authToken string
	done      chan error
	closeOnce sync.Once
	closeErr  error
	log       io.Writer
	logMu     sync.Mutex

	classificationPrefixLimit int
	approvalCaptureLimit      int

	clientMu sync.Mutex
	client   bool
	closed   bool
	clientWS *websocket.Conn

	sharedThread string
	sharedReady  func(bool)

	transportWriteMu sync.Mutex
	clientWriteMu    sync.Mutex
	approvalMu       sync.Mutex
	approvals        map[string]*brokerApprovalState
	approvalOrder    []string
}

type brokerApprovalState struct {
	done     chan struct{}
	response []byte
}

type RemoteBrokerOptions struct {
	Starter              AppServerTransportStarter
	StartRequest         AppServerStartRequest
	ApprovalMode         ApprovalMode
	ServerRequestHandler AppServerServerRequestHandler
	ListenAddress        string
	Log                  io.Writer
	SharedThread         string     // empty for a new shared thread
	SharedReady          func(bool) // optional native subscription observer
}

func StartRemoteBroker(ctx context.Context, options RemoteBrokerOptions) (*RemoteBroker, error) {
	starter := options.Starter
	if starter == nil {
		starter = PolicyAppServerStarter{}
	}
	transport, err := starter.StartAppServer(ctx, options.StartRequest)
	if err != nil {
		return nil, err
	}
	listen := strings.TrimSpace(options.ListenAddress)
	if listen == "" {
		listen = "127.0.0.1:0"
	}
	listener, err := net.Listen("tcp", listen)
	if err != nil {
		_ = transport.Close()
		return nil, fmt.Errorf("listen for app-server broker: %w", err)
	}
	handler := options.ServerRequestHandler
	if handler == nil && options.ApprovalMode == ApprovalModeAutomatic {
		handler = AutomaticApprovalHandler{Delay: DefaultApprovalDelay}
	}
	token, err := newRemoteBrokerCapability()
	if err != nil {
		_ = listener.Close()
		_ = transport.Close()
		return nil, err
	}
	broker := &RemoteBroker{
		transport:                 transport,
		sharedThread:              options.SharedThread,
		sharedReady:               options.SharedReady,
		handler:                   handler,
		listener:                  listener,
		url:                       "ws://" + listener.Addr().String(),
		authToken:                 token,
		done:                      make(chan error, 1),
		log:                       options.Log,
		approvals:                 make(map[string]*brokerApprovalState),
		classificationPrefixLimit: defaultRemoteBrokerClassificationPrefixLimit,
		approvalCaptureLimit:      defaultRemoteBrokerApprovalCaptureLimit,
	}
	broker.server = &http.Server{
		Handler:           broker,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       2 * time.Minute,
	}
	go func() {
		err := broker.server.Serve(listener)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		broker.done <- err
		close(broker.done)
	}()
	return broker, nil
}

func (b *RemoteBroker) URL() string {
	if b == nil {
		return ""
	}
	return b.url
}

func (b *RemoteBroker) AuthToken() string {
	if b == nil {
		return ""
	}
	return b.authToken
}

func (b *RemoteBroker) Done() <-chan error {
	if b == nil {
		closed := make(chan error)
		close(closed)
		return closed
	}
	return b.done
}

func (b *RemoteBroker) ServeHTTP(w http.ResponseWriter, request *http.Request) {
	if request.URL.Path != "/" || request.URL.RawQuery != "" {
		b.logf("remote broker rejected request with unsupported path=%q query_present=%t", request.URL.Path, request.URL.RawQuery != "")
		http.NotFound(w, request)
		return
	}
	presented := strings.TrimSpace(request.Header.Get("Authorization"))
	if !strings.HasPrefix(presented, "Bearer ") {
		b.logf("remote broker rejected request without bearer capability")
		w.Header().Set("WWW-Authenticate", "Bearer")
		http.Error(w, "unauthorized app-server broker client", http.StatusUnauthorized)
		return
	}
	presented = strings.TrimSpace(strings.TrimPrefix(presented, "Bearer "))
	if subtle.ConstantTimeCompare([]byte(presented), []byte(b.authToken)) != 1 {
		b.logf("remote broker rejected request with invalid bearer capability")
		w.Header().Set("WWW-Authenticate", "Bearer")
		http.Error(w, "unauthorized app-server broker client", http.StatusUnauthorized)
		return
	}
	b.clientMu.Lock()
	if b.client {
		b.clientMu.Unlock()
		b.logf("remote broker rejected a second concurrent client")
		http.Error(w, "app-server broker already has a client", http.StatusConflict)
		return
	}
	b.client = true
	b.clientMu.Unlock()
	defer func() {
		b.clientMu.Lock()
		b.client = false
		b.clientMu.Unlock()
	}()

	upgrader := websocket.Upgrader{
		CheckOrigin: func(request *http.Request) bool {
			origin := strings.TrimSpace(request.Header.Get("Origin"))
			return origin == "" || strings.Contains(origin, request.Host)
		},
		EnableCompression: true,
	}
	connection, err := upgrader.Upgrade(w, request, nil)
	if err != nil {
		b.logf("remote broker WebSocket upgrade failed: %v", err)
		return
	}
	b.clientMu.Lock()
	if b.closed {
		b.clientMu.Unlock()
		_ = connection.Close()
		return
	}
	b.clientWS = connection
	b.clientMu.Unlock()
	defer func() {
		b.clientMu.Lock()
		if b.clientWS == connection {
			b.clientWS = nil
		}
		b.clientMu.Unlock()
	}()
	defer connection.Close()
	b.serveConnection(request.Context(), connection)
}

func (b *RemoteBroker) logf(format string, args ...any) {
	if b == nil || b.log == nil {
		return
	}
	b.logMu.Lock()
	defer b.logMu.Unlock()
	_, _ = fmt.Fprintf(b.log, format+"\n", args...)
}

func (b *RemoteBroker) serveConnection(parent context.Context, connection *websocket.Conn) {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	errors := make(chan error, 2)
	var subscription *brokerSubscription
	if b.sharedReady != nil {
		subscription = &brokerSubscription{thread: b.sharedThread, ready: b.sharedReady}
		defer subscription.close()
	}
	go b.relayClientToAppServer(ctx, connection, errors, subscription)
	go b.relayAppServerToClient(ctx, connection, errors, subscription)
	if err := <-errors; err != nil {
		b.logf("remote broker connection ended: %v", err)
	}
}

func (b *RemoteBroker) relayClientToAppServer(ctx context.Context, connection *websocket.Conn, done chan<- error, subscription *brokerSubscription) {
	for {
		messageType, payload, err := connection.ReadMessage()
		if err != nil {
			sendBrokerError(ctx, done, err)
			return
		}
		if messageType != websocket.TextMessage {
			continue
		}
		if subscription != nil {
			subscription.request(payload)
		}
		if err := b.writeTransport(ctx, payload); err != nil {
			sendBrokerError(ctx, done, err)
			return
		}
	}
}

func (b *RemoteBroker) relayAppServerToClient(ctx context.Context, connection *websocket.Conn, done chan<- error, subscription *brokerSubscription) {
	for {
		gate := newRemoteBrokerRecordGate(ctx, b, connection)
		write := gate.WriteChunk
		var response subscriptionResponse
		if subscription != nil {
			write = func(chunk []byte) error {
				if !response.stopped && subscription.awaitingResponse() {
					response.scan(chunk)
				}
				return gate.WriteChunk(chunk)
			}
		}
		read, err := readAppServerRecord(ctx, b.transport, write)
		if err != nil {
			gate.Abort()
			sendBrokerError(ctx, done, err)
			return
		}
		if !read {
			gate.Abort()
			sendBrokerError(ctx, done, errAppServerProcessStdoutClosed)
			return
		}
		if response.matched {
			subscription.response(response.id, response.success)
		}
		if err := gate.Finish(); err != nil {
			gate.Abort()
			sendBrokerError(ctx, done, err)
			return
		}
	}
}

func newRemoteBrokerCapability() (string, error) {
	raw := make([]byte, 24)
	if _, err := rand.Read(raw); err != nil {
		return "", fmt.Errorf("generate app-server broker capability: %w", err)
	}
	return base64.RawURLEncoding.EncodeToString(raw), nil
}

func (b *RemoteBroker) writeTransport(ctx context.Context, line []byte) error {
	b.transportWriteMu.Lock()
	defer b.transportWriteMu.Unlock()
	return b.transport.WriteLine(ctx, line)
}

func (b *RemoteBroker) writeClient(connection *websocket.Conn, line []byte) error {
	b.clientWriteMu.Lock()
	defer b.clientWriteMu.Unlock()
	return connection.WriteMessage(websocket.TextMessage, line)
}

func (b *RemoteBroker) handleServerRequest(ctx context.Context, connection *websocket.Conn, request appServerMessage, raw []byte) error {
	key := string(bytes.TrimSpace(request.ID)) + "\x00" + strings.TrimSpace(request.Method)
	state, owner := b.approvalState(key)
	if !owner {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-state.done:
			if len(state.response) > 0 {
				if err := b.writeTransport(ctx, state.response); err != nil {
					return err
				}
			}
		}
		return nil
	}

	result, handled, err := b.handler.HandleServerRequest(ctx, request.Method, request.Params)
	if err != nil {
		b.finishApprovalState(key, state, nil)
		return err
	}
	if !handled {
		b.finishApprovalState(key, state, nil)
		return b.writeClient(connection, raw)
	}
	response := appServerResultResponse{JSONRPC: "2.0", ID: request.ID, Result: result}
	encoded, err := json.Marshal(response)
	if err != nil {
		b.finishApprovalState(key, state, nil)
		return err
	}
	b.finishApprovalState(key, state, encoded)
	return b.writeTransport(ctx, encoded)
}

func (b *RemoteBroker) approvalState(key string) (*brokerApprovalState, bool) {
	b.approvalMu.Lock()
	defer b.approvalMu.Unlock()
	if state, ok := b.approvals[key]; ok {
		return state, false
	}
	state := &brokerApprovalState{done: make(chan struct{})}
	b.approvals[key] = state
	return state, true
}

func (b *RemoteBroker) finishApprovalState(key string, state *brokerApprovalState, response []byte) {
	b.approvalMu.Lock()
	state.response = append([]byte(nil), response...)
	close(state.done)
	b.approvalOrder = append(b.approvalOrder, key)
	for len(b.approvalOrder) > 1024 {
		drop := b.approvalOrder[0]
		b.approvalOrder = b.approvalOrder[1:]
		if previous := b.approvals[drop]; previous != state {
			delete(b.approvals, drop)
		}
	}
	b.approvalMu.Unlock()
}

func sendBrokerError(ctx context.Context, destination chan<- error, err error) {
	select {
	case destination <- err:
	case <-ctx.Done():
	}
}

func (b *RemoteBroker) Close(ctx context.Context) error {
	if b == nil {
		return nil
	}
	b.closeOnce.Do(func() {
		b.clientMu.Lock()
		b.closed = true
		connection := b.clientWS
		b.clientWS = nil
		b.clientMu.Unlock()
		if connection != nil {
			_ = connection.Close()
		}
		if b.server != nil {
			b.closeErr = b.server.Shutdown(ctx)
		}
		if b.transport != nil {
			if err := b.transport.Close(); b.closeErr == nil {
				b.closeErr = err
			}
		}
	})
	return b.closeErr
}
