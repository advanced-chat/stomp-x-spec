package main

import (
	"net/http/httptest"
	"testing"
)

func TestNormalizeAckMode(t *testing.T) {
	cases := map[string]string{
		"":                  "auto",
		"auto":              "auto",
		"client":            "client",
		"client-individual": "client-individual",
		"CLIENT":            "client",
		"unknown":           "auto",
	}

	for in, want := range cases {
		got := normalizeAckMode(in)
		if got != want {
			t.Fatalf("normalizeAckMode(%q) = %q; want %q", in, got, want)
		}
	}
}

func TestSupportsVersion12(t *testing.T) {
	cases := map[string]bool{
		"1.2":     true,
		"1.0,1.1": false,
		"1.1,1.2": true,
		" 1.2 ":   true,
		"":        false,
	}

	for in, want := range cases {
		if got := supportsVersion12(in); got != want {
			t.Fatalf("supportsVersion12(%q) = %v; want %v", in, got, want)
		}
	}
}

func TestFrameHeaderEscapeRoundTrip(t *testing.T) {
	original := "value:with\nnewlines\rand\\slashes"
	encoded := encodeHeaderToken(original)
	decoded := decodeHeaderToken(encoded)
	if decoded != original {
		t.Fatalf("decoded header = %q; want %q", decoded, original)
	}
}

func TestParseFrameHonorsContentLength(t *testing.T) {
	frame := parseFrame("SEND\ncontent-length:5\n\n123456789")
	if frame.Body != "12345" {
		t.Fatalf("frame body = %q; want %q", frame.Body, "12345")
	}
}

func TestAckPendingClientIndividual(t *testing.T) {
	srv := newServer()
	conn := &clientConn{
		subscriptions: map[string]*subscription{
			"sub-1": {id: "sub-1", ackMode: "client-individual"},
		},
		pendingAcks: make(map[string]pendingAck),
	}

	first := srv.registerPendingAck(conn, "sub-1")
	second := srv.registerPendingAck(conn, "sub-1")

	if !srv.ackPending(conn, second) {
		t.Fatalf("ackPending returned false for known ack id")
	}
	if _, ok := conn.pendingAcks[first]; !ok {
		t.Fatalf("client-individual ACK should not remove prior pending ACK")
	}
}

func TestAckPendingClientCumulative(t *testing.T) {
	srv := newServer()
	conn := &clientConn{
		subscriptions: map[string]*subscription{
			"sub-1": {id: "sub-1", ackMode: "client"},
		},
		pendingAcks: make(map[string]pendingAck),
	}

	first := srv.registerPendingAck(conn, "sub-1")
	second := srv.registerPendingAck(conn, "sub-1")
	third := srv.registerPendingAck(conn, "sub-1")

	if !srv.ackPending(conn, second) {
		t.Fatalf("ackPending returned false for known ack id")
	}
	if _, ok := conn.pendingAcks[first]; ok {
		t.Fatalf("client ACK should remove earlier ACK ids")
	}
	if _, ok := conn.pendingAcks[third]; !ok {
		t.Fatalf("client ACK should not remove later ACK ids")
	}
}

func TestHeaderOverrideHelpers(t *testing.T) {
	headers := map[string]string{
		"page": "4",
		"size": "15",
		"sort": "id,desc",
	}

	if got := intHeader(headers, "page", 1); got != 4 {
		t.Fatalf("intHeader page = %d; want 4", got)
	}
	if got := intHeader(headers, "unknown", 2); got != 2 {
		t.Fatalf("intHeader unknown = %d; want 2", got)
	}
	if got := stringHeader(headers, "sort", "id,asc"); got != "id,desc" {
		t.Fatalf("stringHeader sort = %q; want id,desc", got)
	}
	if got := stringHeader(headers, "missing", "fallback"); got != "fallback" {
		t.Fatalf("stringHeader missing = %q; want fallback", got)
	}
}

func TestIsRelayDestination(t *testing.T) {
	cases := map[string]bool{
		"/application/user.relay":                                                   true,
		"/application/channels.relay.page.0.size.10.sort.id,asc":                    true,
		"/application/channels/1.messages.relay.start..next.2.size.5.relation.NEXT": true,
		"/application/channels.create":                                              false,
		"/topic/channels":                                                           false,
	}

	for in, want := range cases {
		if got := isRelayDestination(in); got != want {
			t.Fatalf("isRelayDestination(%q) = %v; want %v", in, got, want)
		}
	}
}

func TestApplyAckHeadersAuto(t *testing.T) {
	srv := newServer()
	conn := &clientConn{pendingAcks: make(map[string]pendingAck)}
	sub := &subscription{id: "sub-auto", ackMode: "auto"}
	headers := map[string]string{}

	srv.applyAckHeaders(conn, sub, headers)

	if _, ok := headers["ack"]; ok {
		t.Fatalf("auto ack mode should not add ack header")
	}
	if _, ok := headers["message-id"]; ok {
		t.Fatalf("auto ack mode should not add message-id header")
	}
	if len(conn.pendingAcks) != 0 {
		t.Fatalf("auto ack mode should not register pending ACK ids")
	}
}

func TestApplyAckHeadersClient(t *testing.T) {
	srv := newServer()
	conn := &clientConn{sessionID: "session-test", pendingAcks: make(map[string]pendingAck)}
	sub := &subscription{id: "sub-client", ackMode: "client"}
	headers := map[string]string{}

	srv.applyAckHeaders(conn, sub, headers)

	ackID := headers["ack"]
	if ackID == "" {
		t.Fatalf("client ack mode should add ack header")
	}
	if headers["message-id"] != ackID {
		t.Fatalf("message-id should equal ack id")
	}
	pending, ok := conn.pendingAcks[ackID]
	if !ok {
		t.Fatalf("ack id should be registered as pending")
	}
	if pending.subscriptionID != "sub-client" {
		t.Fatalf("pending ack subscription = %q; want %q", pending.subscriptionID, "sub-client")
	}
}

func TestSplitFramesHonorsContentLengthWithNullByteInBody(t *testing.T) {
	payload := []byte("SEND\ncontent-length:3\n\nA\x00B\x00SEND\ndestination:/topic/test\n\nsecond\x00")
	frames := splitFrames(payload)
	if len(frames) != 2 {
		t.Fatalf("splitFrames frame count = %d; want 2", len(frames))
	}

	first := parseFrame(frames[0])
	if first.Command != "SEND" {
		t.Fatalf("first command = %q; want SEND", first.Command)
	}
	if first.Body != "A\x00B" {
		t.Fatalf("first body = %q; want %q", first.Body, "A\x00B")
	}

	second := parseFrame(frames[1])
	if second.Command != "SEND" {
		t.Fatalf("second command = %q; want SEND", second.Command)
	}
	if second.Body != "second" {
		t.Fatalf("second body = %q; want %q", second.Body, "second")
	}
}

func TestCheckWebSocketOrigin(t *testing.T) {
	allowed := httptest.NewRequest("GET", "http://localhost:8080/stomp-x/websocket", nil)
	allowed.Host = "localhost:8080"
	allowed.Header.Set("Origin", "http://localhost:8080")
	if !checkWebSocketOrigin(allowed) {
		t.Fatalf("expected same-origin request to be allowed")
	}

	blocked := httptest.NewRequest("GET", "http://localhost:8080/stomp-x/websocket", nil)
	blocked.Host = "localhost:8080"
	blocked.Header.Set("Origin", "https://evil.example")
	if checkWebSocketOrigin(blocked) {
		t.Fatalf("expected cross-origin request to be blocked")
	}
}
