package main

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

type stompFrame struct {
	Command string
	Headers map[string]string
	Body    string
}

type subscription struct {
	key         string
	id          string
	destination string
	ackMode     string
	conn        *clientConn
}

type pendingAck struct {
	subscriptionID string
	sequence       uint64
}

type clientConn struct {
	ws             *websocket.Conn
	sessionID      string
	user           string
	userAgent      string
	connected      bool
	subscriptions  map[string]*subscription
	pendingAcks    map[string]pendingAck
	nextMessageSeq uint64
	mu             sync.Mutex
}

type server struct {
	upgrader websocket.Upgrader
	mu       sync.RWMutex
	topics   map[string]map[string]*subscription
	store    *memoryStore
}

func newServer() *server {
	return &server{
		upgrader: websocket.Upgrader{CheckOrigin: checkWebSocketOrigin},
		topics:   make(map[string]map[string]*subscription),
		store:    newMemoryStore(),
	}
}

func main() {
	srv := newServer()
	mux := http.NewServeMux()

	mux.HandleFunc("/stomp-x/websocket", srv.handleWebSocket)
	mux.HandleFunc("/stomp-x", srv.handleSockJSBase)
	mux.HandleFunc("/stomp-x/", srv.handleSockJSBase)

	clientDir := filepath.Join("client")
	mux.Handle("/", http.FileServer(http.Dir(clientDir)))

	addr := ":8080"
	log.Printf("STOMP-X reference server listening on %s", addr)
	log.Printf("Open http://localhost%s/index.html", addr)

	if err := http.ListenAndServe(addr, mux); err != nil {
		log.Fatal(err)
	}
}

func (s *server) handleSockJSBase(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("content-type", "application/json")
	w.WriteHeader(http.StatusNotImplemented)
	_, _ = w.Write([]byte(`{"error":"SockJS transport not implemented in reference server"}`))
}

func (s *server) handleWebSocket(w http.ResponseWriter, r *http.Request) {
	ws, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("upgrade error: %v", err)
		return
	}

	conn := &clientConn{
		ws:            ws,
		sessionID:     newSessionID(),
		subscriptions: make(map[string]*subscription),
		pendingAcks:   make(map[string]pendingAck),
	}

	ws.SetReadLimit(1024 * 1024)
	go s.readLoop(conn)
}

func (s *server) readLoop(c *clientConn) {
	defer func() {
		s.cleanupConn(c)
		_ = c.ws.Close()
	}()

	for {
		_, payload, err := c.ws.ReadMessage()
		if err != nil {
			return
		}

		for _, raw := range splitFrames(payload) {
			if strings.TrimSpace(raw) == "" {
				continue
			}
			frame := parseFrame(raw)
			if frame.Command == "" {
				continue
			}
			s.handleFrame(c, frame)
		}
	}
}

func (s *server) handleFrame(c *clientConn, f stompFrame) {
	switch f.Command {
	case "CONNECT", "STOMP":
		s.handleConnect(c, f)
	case "SUBSCRIBE":
		s.handleSubscribe(c, f)
	case "UNSUBSCRIBE":
		s.handleUnsubscribe(c, f)
	case "SEND":
		s.handleSend(c, f)
	case "ACK":
		s.handleAck(c, f)
	case "NACK":
		s.handleNack(c, f)
	case "DISCONNECT":
		s.handleDisconnect(c, f)
	default:
		s.sendError(c, f, "ClientError", "Unsupported command", "")
	}
}

func (s *server) handleConnect(c *clientConn, f stompFrame) {
	if c.connected {
		s.sendStompError(c, "Already connected")
		return
	}

	if !supportsVersion12(f.Headers["accept-version"]) {
		s.sendStompError(c, "accept-version must include 1.2")
		_ = c.ws.Close()
		return
	}

	user := f.Headers["StompX-User"]
	agent := f.Headers["StompX-User-Agent"]
	if strings.TrimSpace(user) == "" || strings.TrimSpace(agent) == "" {
		s.sendStompError(c, "Missing required StompX-User or StompX-User-Agent")
		_ = c.ws.Close()
		return
	}

	c.user = strings.TrimSpace(user)
	c.userAgent = strings.TrimSpace(agent)
	c.connected = true

	heartbeat := headerOrDefault(f.Headers, "heart-beat", "0,0")
	s.writeFrame(c, stompFrame{
		Command: "CONNECTED",
		Headers: map[string]string{
			"version":    "1.2",
			"session":    c.sessionID,
			"heart-beat": heartbeat,
			"server":     "stomp-x-reference/1.0",
		},
	})
}

func (s *server) handleSubscribe(c *clientConn, f stompFrame) {
	if !s.ensureConnected(c) {
		return
	}

	id := strings.TrimSpace(f.Headers["id"])
	dest := strings.TrimSpace(f.Headers["destination"])
	if id == "" || dest == "" {
		s.sendError(c, f, "RequiredPropertiesMissing", "SUBSCRIBE requires id and destination", "")
		return
	}

	if !isAllowedSubscribeDestination(dest) {
		s.sendError(c, f, "AccessDeniedError", "Unsupported subscribe destination", "")
		return
	}

	if receipt := f.Headers["receipt"]; receipt != "" {
		s.sendReceipt(c, receipt)
	}

	sub := &subscription{
		key:         subscriptionKey(c, id),
		id:          id,
		destination: dest,
		ackMode:     normalizeAckMode(f.Headers["ack"]),
		conn:        c,
	}

	c.mu.Lock()
	if _, exists := c.subscriptions[id]; exists {
		c.mu.Unlock()
		s.sendError(c, f, "ClientError", "Duplicate subscription id", "")
		return
	}
	c.subscriptions[id] = sub
	c.mu.Unlock()

	s.mu.Lock()
	if _, ok := s.topics[dest]; !ok {
		s.topics[dest] = make(map[string]*subscription)
	}
	s.topics[dest][sub.key] = sub
	s.mu.Unlock()

	if isRelayDestination(dest) {
		s.handleRelay(sub, f)
	}
}

func (s *server) handleUnsubscribe(c *clientConn, f stompFrame) {
	if !s.ensureConnected(c) {
		return
	}
	id := strings.TrimSpace(f.Headers["id"])
	if id == "" {
		s.sendError(c, f, "RequiredPropertiesMissing", "UNSUBSCRIBE requires id", "")
		return
	}
	s.removeSubscription(c, id)
	if receipt := f.Headers["receipt"]; receipt != "" {
		s.sendReceipt(c, receipt)
	}
}

func (s *server) handleSend(c *clientConn, f stompFrame) {
	if !s.ensureConnected(c) {
		return
	}

	destination := strings.TrimSpace(f.Headers["destination"])
	if destination == "" {
		s.sendError(c, f, "RequiredPropertiesMissing", "SEND requires destination", "")
		return
	}
	if !strings.HasPrefix(destination, "/application/") {
		s.sendError(c, f, "AccessDeniedError", "SEND destination must be /application/...", "")
		return
	}

	if receipt := f.Headers["receipt"]; receipt != "" {
		s.sendReceipt(c, receipt)
	}

	s.handleAction(c, f, destination)
}

func (s *server) handleAction(c *clientConn, frame stompFrame, destination string) {
	receiptID := frame.Headers["receipt"]

	switch {
	case destination == "/application/echo.action":
		var payload struct {
			Message string `json:"message"`
		}
		if err := json.Unmarshal([]byte(frame.Body), &payload); err != nil {
			s.sendError(c, frame, "ClientError", "Invalid JSON body", "")
			return
		}
		event := eventEnvelope("echo.performed", map[string]any{
			"message": payload.Message,
			"user":    c.user,
		})
		s.publish("/topic/echo", event, receiptID)

	case destination == "/application/channels.create":
		var payload struct {
			Name string `json:"name"`
		}
		if err := json.Unmarshal([]byte(frame.Body), &payload); err != nil || strings.TrimSpace(payload.Name) == "" {
			s.sendError(c, frame, "ClientError", "Invalid JSON body", "")
			return
		}
		ch := s.store.createChannel(strings.TrimSpace(payload.Name))
		event := eventEnvelope("user.channel.created", ch)
		s.publish("/topic/channels", event, receiptID)

	case channelMessageCreateRe.MatchString(destination):
		match := channelMessageCreateRe.FindStringSubmatch(destination)
		channelID, _ := strconv.ParseInt(match[1], 10, 64)

		var payload struct {
			Body string `json:"body"`
		}
		if err := json.Unmarshal([]byte(frame.Body), &payload); err != nil || strings.TrimSpace(payload.Body) == "" {
			s.sendError(c, frame, "ClientError", "Invalid JSON body", "")
			return
		}

		msg, ok := s.store.createMessage(channelID, c.user, strings.TrimSpace(payload.Body))
		if !ok {
			s.sendError(c, frame, "ResourceNotFoundError", "Channel not found", "")
			return
		}
		event := eventEnvelope("channel.message.created", msg)
		s.publish(fmtTopicChannelMessages(channelID), event, receiptID)

	default:
		s.sendError(c, frame, "ClientError", "Unknown action", "")
	}
}

func (s *server) handleAck(c *clientConn, f stompFrame) {
	if !s.ensureConnected(c) {
		return
	}
	ackID := strings.TrimSpace(f.Headers["id"])
	if ackID == "" {
		s.sendError(c, f, "RequiredPropertiesMissing", "ACK requires id", "")
		return
	}
	if !s.ackPending(c, ackID) {
		s.sendError(c, f, "MessageAcknowledgementError", "Unknown ACK id", "")
	}
}

func (s *server) handleNack(c *clientConn, f stompFrame) {
	if !s.ensureConnected(c) {
		return
	}
	ackID := strings.TrimSpace(f.Headers["id"])
	if ackID == "" {
		s.sendError(c, f, "RequiredPropertiesMissing", "NACK requires id", "")
		return
	}
	if !s.nackPending(c, ackID) {
		s.sendError(c, f, "MessageAcknowledgementError", "Unknown NACK id", "")
	}
}

func (s *server) handleDisconnect(c *clientConn, f stompFrame) {
	if receipt := f.Headers["receipt"]; receipt != "" {
		s.sendReceipt(c, receipt)
	}
	_ = c.ws.Close()
}

func (s *server) handleRelay(sub *subscription, frame stompFrame) {
	destination := sub.destination
	headers := frame.Headers

	switch {
	case destination == "/application/user.relay":
		resource := map[string]any{"id": s.store.userID(sub.conn.user), "username": sub.conn.user}
		s.sendRelay(sub, "user.self.relayed", resource)

	case destination == "/application/user.read_file_access_grant.relay":
		s.sendRelay(sub, "user.read_file_access_grant.relayed", map[string]any{"grant": newSessionID()})

	case destination == "/application/user.write_file_access_grant.relay":
		s.sendRelay(sub, "user.write_file_access_grant.relayed", map[string]any{"grant": newSessionID()})

	case channelsCountRelayRe.MatchString(destination):
		s.sendRelay(sub, "channels.count.relayed", map[string]any{"count": s.store.channelCount()})

	case channelRelayRe.MatchString(destination):
		match := channelRelayRe.FindStringSubmatch(destination)
		channelID, _ := strconv.ParseInt(match[1], 10, 64)
		ch, ok := s.store.getChannel(channelID)
		if !ok {
			s.sendRelayError(sub, frame, "ResourceNotFoundError", "Channel not found")
			s.removeSubscription(sub.conn, sub.id)
			return
		}
		s.sendRelay(sub, "channels.channel.relayed", ch)

	case channelsPageRelayRe.MatchString(destination):
		match := channelsPageRelayRe.FindStringSubmatch(destination)
		page := intHeader(headers, "page", atoiOr(match[1], 0))
		size := intHeader(headers, "size", atoiOr(match[2], 10))
		sortBy := stringHeader(headers, "sort", match[3])
		s.sendRelay(sub, "channels.channels.relayed", s.store.pageChannels(page, size, sortBy, destination))

	case channelMessagesCountRelayRe.MatchString(destination):
		match := channelMessagesCountRelayRe.FindStringSubmatch(destination)
		channelID, _ := strconv.ParseInt(match[1], 10, 64)
		s.sendRelay(sub, "channels.channel.messages.count.relayed", map[string]any{"count": s.store.messageCount(channelID)})

	case channelMessagesPageRelayRe.MatchString(destination):
		match := channelMessagesPageRelayRe.FindStringSubmatch(destination)
		channelID, _ := strconv.ParseInt(match[1], 10, 64)
		page := intHeader(headers, "page", atoiOr(match[2], 0))
		size := intHeader(headers, "size", atoiOr(match[3], 10))
		sortBy := stringHeader(headers, "sort", match[4])
		resource, ok := s.store.pageMessages(channelID, page, size, sortBy, destination)
		if !ok {
			s.sendRelayError(sub, frame, "ResourceNotFoundError", "Channel not found")
			s.removeSubscription(sub.conn, sub.id)
			return
		}
		s.sendRelay(sub, "channels.channel.messages.relayed", resource)

	case channelMessagesCursorRelayRe.MatchString(destination):
		match := channelMessagesCursorRelayRe.FindStringSubmatch(destination)
		channelID, _ := strconv.ParseInt(match[1], 10, 64)
		start := stringHeader(headers, "start", match[2])
		next := stringHeader(headers, "next", match[3])
		size := intHeader(headers, "size", atoiOr(match[4], 10))
		relation := strings.ToUpper(stringHeader(headers, "relation", match[5]))
		resource, ok := s.store.cursorMessages(channelID, start, next, size, relation, destination)
		if !ok {
			s.sendRelayError(sub, frame, "ResourceNotFoundError", "Channel not found")
			s.removeSubscription(sub.conn, sub.id)
			return
		}
		s.sendRelay(sub, "channels.channel.messages.relayed", resource)

	default:
		s.sendRelay(sub, "relay.resource", map[string]any{
			"destination": destination,
			"params":      headers,
		})
	}

	// One-shot relay lifecycle.
	s.removeSubscription(sub.conn, sub.id)
}

func (s *server) sendRelay(sub *subscription, eventType string, resource any) {
	s.sendMessageToSubscription(sub, eventEnvelope(eventType, resource), "")
}

func (s *server) sendRelayError(sub *subscription, request stompFrame, code, message string) {
	headers := map[string]string{"id": sub.id}
	if receipt := strings.TrimSpace(request.Headers["receipt"]); receipt != "" {
		headers["receipt"] = receipt
	}
	s.sendError(sub.conn, stompFrame{Command: "SUBSCRIBE", Headers: headers}, code, message, "")
}

func (s *server) publish(destination string, event map[string]any, receiptID string) {
	s.mu.RLock()
	subs := s.topics[destination]
	list := make([]*subscription, 0, len(subs))
	for _, sub := range subs {
		list = append(list, sub)
	}
	s.mu.RUnlock()

	for _, sub := range list {
		s.sendMessageToSubscription(sub, event, receiptID)
	}
}

func (s *server) sendMessageToSubscription(sub *subscription, event map[string]any, receiptID string) {
	bodyBytes, _ := json.Marshal(event)

	headers := map[string]string{
		"destination":    sub.destination,
		"subscription":   sub.id,
		"content-type":   "application/json;charset=UTF-8",
		"content-length": strconv.Itoa(len(bodyBytes)),
	}

	s.applyAckHeaders(sub.conn, sub, headers)
	if receiptID != "" {
		headers["receipt-id"] = receiptID
	}

	s.writeFrame(sub.conn, stompFrame{Command: "MESSAGE", Headers: headers, Body: string(bodyBytes)})
}

func (s *server) sendError(c *clientConn, request stompFrame, code, message, coolOff string) {
	if !c.connected || c.user == "" {
		s.sendStompError(c, message)
		return
	}

	payload := map[string]any{
		"error":     code,
		"message":   message,
		"timestamp": time.Now().UTC().Format(time.RFC3339Nano),
	}
	if coolOff != "" {
		payload["coolOffDuration"] = coolOff
	}

	body := toJSON(payload)

	headers := map[string]string{
		"destination":    "/user/queue/errors",
		"content-type":   "application/json;charset=UTF-8",
		"content-length": strconv.Itoa(len(body)),
	}
	if request.Command == "SUBSCRIBE" {
		if subID := request.Headers["id"]; subID != "" {
			headers["subscription-id"] = subID
		}
	}
	if receipt := request.Headers["receipt"]; receipt != "" {
		headers["receipt-id"] = receipt
	}

	for _, sub := range s.subscriptionsForConnDestination(c, "/user/queue/errors") {
		messageHeaders := copyHeaders(headers)
		messageHeaders["subscription"] = sub.id
		s.applyAckHeaders(c, sub, messageHeaders)
		s.writeFrame(c, stompFrame{Command: "MESSAGE", Headers: messageHeaders, Body: body})
	}
}

func (s *server) subscriptionsForConnDestination(c *clientConn, destination string) []*subscription {
	s.mu.RLock()
	defer s.mu.RUnlock()

	topicSubs := s.topics[destination]
	out := make([]*subscription, 0, len(topicSubs))
	for _, sub := range topicSubs {
		if sub.conn == c {
			out = append(out, sub)
		}
	}
	return out
}

func (s *server) sendStompError(c *clientConn, message string) {
	s.writeFrame(c, stompFrame{Command: "ERROR", Headers: map[string]string{"message": message}})
}

func (s *server) sendReceipt(c *clientConn, id string) {
	s.writeFrame(c, stompFrame{Command: "RECEIPT", Headers: map[string]string{"receipt-id": id}})
}

func (s *server) writeFrame(c *clientConn, f stompFrame) {
	compiled := compileFrame(f)
	c.mu.Lock()
	_ = c.ws.WriteMessage(websocket.TextMessage, []byte(compiled))
	c.mu.Unlock()
}

func (s *server) ensureConnected(c *clientConn) bool {
	if c.connected {
		return true
	}
	s.sendStompError(c, "Not connected")
	return false
}

func (s *server) cleanupConn(c *clientConn) {
	c.mu.Lock()
	ids := make([]string, 0, len(c.subscriptions))
	for id := range c.subscriptions {
		ids = append(ids, id)
	}
	c.mu.Unlock()

	for _, id := range ids {
		s.removeSubscription(c, id)
	}
}

func (s *server) removeSubscription(c *clientConn, id string) {
	c.mu.Lock()
	sub := c.subscriptions[id]
	delete(c.subscriptions, id)
	c.mu.Unlock()
	if sub == nil {
		return
	}

	c.mu.Lock()
	for ackID, pending := range c.pendingAcks {
		if pending.subscriptionID == id {
			delete(c.pendingAcks, ackID)
		}
	}
	c.mu.Unlock()

	s.mu.Lock()
	if byKey, ok := s.topics[sub.destination]; ok {
		delete(byKey, sub.key)
		if len(byKey) == 0 {
			delete(s.topics, sub.destination)
		}
	}
	s.mu.Unlock()
}

func (s *server) registerPendingAck(c *clientConn, subscriptionID string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nextMessageSeq++
	ackID := fmt.Sprintf("%s-%d", c.sessionID, c.nextMessageSeq)
	c.pendingAcks[ackID] = pendingAck{subscriptionID: subscriptionID, sequence: c.nextMessageSeq}
	return ackID
}

func (s *server) applyAckHeaders(c *clientConn, sub *subscription, headers map[string]string) {
	if sub.ackMode == "auto" {
		return
	}
	ackID := s.registerPendingAck(c, sub.id)
	headers["message-id"] = ackID
	headers["ack"] = ackID
}

func (s *server) ackPending(c *clientConn, ackID string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	pending, ok := c.pendingAcks[ackID]
	if !ok {
		return false
	}
	delete(c.pendingAcks, ackID)

	sub := c.subscriptions[pending.subscriptionID]
	if sub == nil || sub.ackMode != "client" {
		return true
	}

	for id, candidate := range c.pendingAcks {
		if candidate.subscriptionID == pending.subscriptionID && candidate.sequence <= pending.sequence {
			delete(c.pendingAcks, id)
		}
	}
	return true
}

func (s *server) nackPending(c *clientConn, ackID string) bool {
	return s.ackPending(c, ackID)
}

func parseFrame(raw string) stompFrame {
	parts := strings.SplitN(raw, "\n\n", 2)
	headerPart := parts[0]
	body := ""
	if len(parts) > 1 {
		body = parts[1]
	}

	lines := strings.Split(headerPart, "\n")
	if len(lines) == 0 {
		return stompFrame{}
	}

	frame := stompFrame{Command: strings.TrimSpace(lines[0]), Headers: make(map[string]string), Body: body}
	for _, line := range lines[1:] {
		if strings.TrimSpace(line) == "" {
			continue
		}
		idx := strings.IndexByte(line, ':')
		if idx < 0 {
			continue
		}
		key := decodeHeaderToken(strings.TrimSpace(line[:idx]))
		val := decodeHeaderToken(line[idx+1:])
		frame.Headers[key] = val
	}
	if rawLen, ok := frame.Headers["content-length"]; ok {
		if n, err := strconv.Atoi(strings.TrimSpace(rawLen)); err == nil && n >= 0 && n <= len(frame.Body) {
			frame.Body = frame.Body[:n]
		}
	}
	return frame
}

func compileFrame(f stompFrame) string {
	var b strings.Builder
	b.WriteString(f.Command)
	b.WriteByte('\n')
	for k, v := range f.Headers {
		b.WriteString(encodeHeaderToken(k))
		b.WriteByte(':')
		b.WriteString(encodeHeaderToken(v))
		b.WriteByte('\n')
	}
	b.WriteByte('\n')
	b.WriteString(f.Body)
	b.WriteByte(0)
	return b.String()
}

func splitFrames(payload []byte) []string {
	frames := make([]string, 0, 4)
	i := 0
	for i < len(payload) {
		for i < len(payload) && (payload[i] == '\n' || payload[i] == '\r' || payload[i] == 0) {
			i++
		}
		if i >= len(payload) {
			break
		}

		headerBoundary := bytes.Index(payload[i:], []byte("\n\n"))
		if headerBoundary < 0 {
			break
		}
		headerBoundary += i
		bodyStart := headerBoundary + 2

		frameEnd := -1
		if contentLength, ok := contentLengthFromHeader(payload[i:headerBoundary]); ok {
			bodyEnd := bodyStart + contentLength
			if bodyEnd > len(payload) {
				break
			}
			frameEnd = bodyEnd
		} else {
			nullBoundary := bytes.IndexByte(payload[bodyStart:], 0)
			if nullBoundary < 0 {
				break
			}
			frameEnd = bodyStart + nullBoundary
		}

		frames = append(frames, string(payload[i:frameEnd]))
		i = frameEnd
		if i < len(payload) && payload[i] == 0 {
			i++
		}
	}
	return frames
}

func contentLengthFromHeader(header []byte) (int, bool) {
	lines := strings.Split(string(header), "\n")
	for _, line := range lines[1:] {
		idx := strings.IndexByte(line, ':')
		if idx < 0 {
			continue
		}
		key := decodeHeaderToken(strings.TrimSpace(line[:idx]))
		if key != "content-length" {
			continue
		}
		value := decodeHeaderToken(line[idx+1:])
		n, err := strconv.Atoi(strings.TrimSpace(value))
		if err != nil || n < 0 {
			return 0, false
		}
		return n, true
	}
	return 0, false
}

func checkWebSocketOrigin(r *http.Request) bool {
	origin := strings.TrimSpace(r.Header.Get("Origin"))
	if origin == "" {
		return true
	}
	originURL, err := url.Parse(origin)
	if err != nil {
		return false
	}
	return strings.EqualFold(originURL.Host, r.Host)
}

func encodeHeaderToken(value string) string {
	replacer := strings.NewReplacer(
		"\\", "\\\\",
		"\n", "\\n",
		"\r", "\\r",
		":", "\\c",
	)
	return replacer.Replace(value)
}

func decodeHeaderToken(value string) string {
	replacer := strings.NewReplacer(
		"\\r", "\r",
		"\\n", "\n",
		"\\c", ":",
		"\\\\", "\\",
	)
	return replacer.Replace(value)
}

func normalizeAckMode(mode string) string {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "client":
		return "client"
	case "client-individual":
		return "client-individual"
	default:
		return "auto"
	}
}

func supportsVersion12(raw string) bool {
	for _, v := range strings.Split(raw, ",") {
		if strings.TrimSpace(v) == "1.2" {
			return true
		}
	}
	return false
}

func isAllowedSubscribeDestination(dest string) bool {
	return strings.HasPrefix(dest, "/topic/") || strings.HasPrefix(dest, "/user/queue/") || strings.HasPrefix(dest, "/application/")
}

func isRelayDestination(dest string) bool {
	return strings.HasSuffix(dest, ".relay") || strings.Contains(dest, ".relay.")
}

func eventEnvelope(eventType string, resource any) map[string]any {
	return map[string]any{
		"type":     eventType,
		"resource": resource,
	}
}

func subscriptionKey(c *clientConn, id string) string {
	return c.sessionID + ":" + id
}

func copyHeaders(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func headerOrDefault(headers map[string]string, key, fallback string) string {
	if value := strings.TrimSpace(headers[key]); value != "" {
		return value
	}
	return fallback
}

func toJSON(v any) string {
	bytes, _ := json.Marshal(v)
	return string(bytes)
}

func newSessionID() string {
	raw := make([]byte, 16)
	_, _ = rand.Read(raw)
	return "session-" + hex.EncodeToString(raw)
}

func fmtTopicChannelMessages(channelID int64) string {
	return "/topic/channels/" + strconv.FormatInt(channelID, 10) + ".messages"
}

var (
	channelsPageRelayRe          = regexp.MustCompile(`^/application/channels\.relay\.page\.([0-9]+)\.size\.([0-9]+)\.sort\.([A-Za-z0-9._,-]+)$`)
	channelRelayRe               = regexp.MustCompile(`^/application/channels/([0-9]+)\.relay$`)
	channelMessagesPageRelayRe   = regexp.MustCompile(`^/application/channels/([0-9]+)\.messages\.relay\.page\.([0-9]+)\.size\.([0-9]+)\.sort\.([A-Za-z0-9._,-]+)$`)
	channelMessagesCursorRelayRe = regexp.MustCompile(`^/application/channels/([0-9]+)\.messages\.relay\.start\.([^.]*)\.next\.([^.]*)\.size\.([0-9]+)\.relation\.([A-Za-z]+)$`)
	channelMessagesCountRelayRe  = regexp.MustCompile(`^/application/channels/([0-9]+)\.messages\.count\.relay$`)
	channelsCountRelayRe         = regexp.MustCompile(`^/application/channels\.count\.relay$`)
	channelMessageCreateRe       = regexp.MustCompile(`^/application/channels/([0-9]+)\.messages\.create$`)
)

type channel struct {
	ID        int64  `json:"id"`
	Name      string `json:"name"`
	CreatedAt string `json:"createdAt"`
}

type message struct {
	ID        int64  `json:"id"`
	ChannelID int64  `json:"channelId"`
	User      string `json:"user"`
	Body      string `json:"body"`
	CreatedAt string `json:"createdAt"`
}

type memoryStore struct {
	mu            sync.Mutex
	nextChannelID int64
	nextMessageID int64
	channels      map[int64]*channel
	messages      map[int64][]*message
}

func newMemoryStore() *memoryStore {
	return &memoryStore{
		nextChannelID: 1,
		nextMessageID: 1,
		channels:      make(map[int64]*channel),
		messages:      make(map[int64][]*message),
	}
}

func (m *memoryStore) createChannel(name string) *channel {
	m.mu.Lock()
	defer m.mu.Unlock()
	id := m.nextChannelID
	m.nextChannelID++
	ch := &channel{ID: id, Name: name, CreatedAt: time.Now().UTC().Format(time.RFC3339Nano)}
	m.channels[id] = ch
	return ch
}

func (m *memoryStore) getChannel(id int64) (*channel, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	ch, ok := m.channels[id]
	if !ok {
		return nil, false
	}
	copy := *ch
	return &copy, true
}

func (m *memoryStore) channelCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.channels)
}

func (m *memoryStore) createMessage(channelID int64, user, body string) (*message, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.channels[channelID]; !ok {
		return nil, false
	}
	id := m.nextMessageID
	m.nextMessageID++
	msg := &message{ID: id, ChannelID: channelID, User: user, Body: body, CreatedAt: time.Now().UTC().Format(time.RFC3339Nano)}
	m.messages[channelID] = append(m.messages[channelID], msg)
	return msg, true
}

func (m *memoryStore) messageCount(channelID int64) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.messages[channelID])
}

func (m *memoryStore) pageChannels(page, size int, sortValue, destination string) map[string]any {
	m.mu.Lock()
	defer m.mu.Unlock()
	list := make([]*channel, 0, len(m.channels))
	for _, ch := range m.channels {
		list = append(list, ch)
	}
	sort.Slice(list, func(i, j int) bool {
		if strings.Contains(strings.ToLower(sortValue), "desc") {
			return list[i].ID > list[j].ID
		}
		return list[i].ID < list[j].ID
	})
	if size <= 0 {
		size = 10
	}
	if page < 0 {
		page = 0
	}
	total := len(list)
	totalPages := pageCount(total, size)
	start, end := bounds(page, size, total)
	content := make([]*channel, 0, end-start)
	for _, ch := range list[start:end] {
		copy := *ch
		content = append(content, &copy)
	}
	return map[string]any{
		"content": content,
		"page": map[string]any{
			"size":          size,
			"totalElements": total,
			"totalPages":    totalPages,
			"number":        page,
		},
		"_relays": pageRelays(destination, page, size, totalPages),
	}
}

func (m *memoryStore) pageMessages(channelID int64, page, size int, sortValue, destination string) (map[string]any, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.channels[channelID]; !ok {
		return nil, false
	}
	list := append([]*message{}, m.messages[channelID]...)
	sort.Slice(list, func(i, j int) bool {
		if strings.Contains(strings.ToLower(sortValue), "desc") {
			return list[i].ID > list[j].ID
		}
		return list[i].ID < list[j].ID
	})
	if size <= 0 {
		size = 10
	}
	if page < 0 {
		page = 0
	}
	total := len(list)
	totalPages := pageCount(total, size)
	start, end := bounds(page, size, total)
	content := make([]*message, 0, end-start)
	for _, msg := range list[start:end] {
		copy := *msg
		content = append(content, &copy)
	}
	return map[string]any{
		"content": content,
		"page": map[string]any{
			"size":          size,
			"totalElements": total,
			"totalPages":    totalPages,
			"number":        page,
		},
		"_relays": pageRelays(destination, page, size, totalPages),
	}, true
}

func (m *memoryStore) cursorMessages(channelID int64, start, next string, size int, relation, destination string) (map[string]any, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.channels[channelID]; !ok {
		return nil, false
	}
	list := append([]*message{}, m.messages[channelID]...)
	sort.Slice(list, func(i, j int) bool { return list[i].ID < list[j].ID })
	if size <= 0 {
		size = 10
	}

	startID := int64(0)
	if relation == "NEXT" && next != "" {
		if parsed, err := strconv.ParseInt(next, 10, 64); err == nil {
			startID = parsed
		}
	} else if start != "" {
		if parsed, err := strconv.ParseInt(start, 10, 64); err == nil {
			startID = parsed
		}
	}

	content := make([]*message, 0, size)
	for _, msg := range list {
		if msg.ID <= startID {
			continue
		}
		copy := *msg
		content = append(content, &copy)
		if len(content) == size {
			break
		}
	}

	nextCursor := ""
	if len(content) > 0 {
		nextCursor = strconv.FormatInt(content[len(content)-1].ID, 10)
	}

	return map[string]any{
		"content": content,
		"page": map[string]any{
			"size":  size,
			"total": len(list),
			"start": start,
			"next":  nextCursor,
		},
		"_relays": cursorRelays(destination),
	}, true
}

func (m *memoryStore) userID(username string) int64 {
	total := int64(0)
	for _, r := range username {
		total += int64(r)
	}
	if total == 0 {
		return 1
	}
	return total
}

func pageRelays(self string, page, size, totalPages int) map[string]any {
	relays := map[string]any{"self": self}
	if page > 0 {
		relays["prev"] = replacePage(self, page-1, size)
		relays["first"] = replacePage(self, 0, size)
	}
	if page+1 < totalPages {
		relays["next"] = replacePage(self, page+1, size)
		relays["last"] = replacePage(self, totalPages-1, size)
	}
	return relays
}

func cursorRelays(self string) map[string]any {
	return map[string]any{"self": self}
}

func replacePage(dest string, page, size int) string {
	out := channelsPageRelayRe.ReplaceAllString(dest, "/application/channels.relay.page."+strconv.Itoa(page)+".size."+strconv.Itoa(size)+".sort.$3")
	out = channelMessagesPageRelayRe.ReplaceAllString(out, "/application/channels/$1.messages.relay.page."+strconv.Itoa(page)+".size."+strconv.Itoa(size)+".sort.$4")
	return out
}

func pageCount(total, size int) int {
	if total == 0 {
		return 0
	}
	pages := total / size
	if total%size != 0 {
		pages++
	}
	return pages
}

func bounds(page, size, total int) (int, int) {
	start := page * size
	end := start + size
	if start > total {
		start = total
	}
	if end > total {
		end = total
	}
	return start, end
}

func atoiOr(raw string, fallback int) int {
	value, err := strconv.Atoi(raw)
	if err != nil {
		return fallback
	}
	return value
}

func intHeader(headers map[string]string, key string, fallback int) int {
	if raw, ok := headers[key]; ok {
		return atoiOr(raw, fallback)
	}
	return fallback
}

func stringHeader(headers map[string]string, key, fallback string) string {
	if raw, ok := headers[key]; ok && strings.TrimSpace(raw) != "" {
		return raw
	}
	return fallback
}
