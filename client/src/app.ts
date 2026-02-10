type FrameHeaders = Record<string, string>;

type Frame = {
  command: string;
  headers: FrameHeaders;
  body?: string;
};

type EventEnvelope = {
  type: string;
  resource: unknown;
  [key: string]: unknown;
};

type ErrorPayload = {
  error: string;
  message: string;
  timestamp: string;
  coolOffDuration?: string;
};

type AckMode = "auto" | "client" | "client-individual";

type Subscription = {
  destination: string;
  ack: AckMode;
  relay: boolean;
  handler: (frame: Frame) => void;
};

class StompXClient {
  private socket?: WebSocket;
  private connected = false;
  private subscriptions = new Map<string, Subscription>();
  private pendingFrames: Frame[] = [];

  constructor(private log: (msg: string) => void) {}

  connect(url: string, user: string) {
    if (this.socket && (this.socket.readyState === WebSocket.OPEN || this.socket.readyState === WebSocket.CONNECTING)) {
      this.log("Socket is already open or connecting");
      return;
    }

    this.socket = new WebSocket(url);
    this.socket.onopen = () => {
      this.sendImmediately({
        command: "CONNECT",
        headers: {
          "accept-version": "1.2",
          "heart-beat": "10000,10000",
          "StompX-User": user,
          "StompX-User-Agent": "stomp-x-browser/1.0.0"
        }
      });
    };

    this.socket.onmessage = (event) => {
      for (const raw of splitFrames(String(event.data ?? ""))) {
        if (!raw.trim()) continue;
        this.handleFrame(parseFrame(raw));
      }
    };

    this.socket.onerror = () => this.log("WebSocket error");
    this.socket.onclose = () => {
      this.connected = false;
      this.pendingFrames = [];
      this.subscriptions.clear();
      this.log("Socket closed");
    };
  }

  disconnect() {
    if (!this.socket) return;
    this.send({ command: "DISCONNECT", headers: { receipt: this.newReceipt() } });
  }

  subscribe(destination: string, handler: (frame: Frame) => void, ack: AckMode = "client-individual"): string {
    const id = `sub-${crypto.randomUUID()}`;
    this.subscriptions.set(id, { destination, ack, relay: false, handler });
    this.send({
      command: "SUBSCRIBE",
      headers: {
        id,
        destination,
        ack,
        receipt: this.newReceipt()
      }
    });
    return id;
  }

  relay(destination: string, handler: (frame: Frame) => void): string {
    const id = this.subscribe(destination, (frame) => {
      handler(frame);
      this.unsubscribe(id);
    }, "client-individual");

    const entry = this.subscriptions.get(id);
    if (entry) {
      entry.relay = true;
    }
    return id;
  }

  unsubscribe(id: string) {
    if (!this.subscriptions.has(id)) return;
    this.send({ command: "UNSUBSCRIBE", headers: { id, receipt: this.newReceipt() } });
    this.subscriptions.delete(id);
  }

  sendJson(destination: string, body: unknown) {
    const payload = JSON.stringify(body);
    this.send({
      command: "SEND",
      headers: {
        destination,
        "content-type": "application/json;charset=UTF-8",
        "content-length": byteLength(payload).toString(),
        receipt: this.newReceipt()
      },
      body: payload
    });
  }

  private handleFrame(frame: Frame) {
    this.log(`<< ${frame.command} ${JSON.stringify(frame.headers)}`);

    if (frame.command === "CONNECTED") {
      this.connected = true;
      this.log(`Connected (session=${frame.headers["session"] || "n/a"})`);
      this.flushPending();
      return;
    }

    if (frame.command === "RECEIPT") {
      this.log(`Receipt confirmed: ${frame.headers["receipt-id"] || "n/a"}`);
      return;
    }

    if (frame.command === "ERROR") {
      this.log(`STOMP ERROR: ${frame.headers["message"] || "unknown"}`);
      return;
    }

    if (frame.command !== "MESSAGE") {
      return;
    }

    const subscriptionID = frame.headers["subscription"];
    if (!subscriptionID) return;

    const sub = this.subscriptions.get(subscriptionID);
    if (!sub) {
      this.log(`MESSAGE for unknown subscription ${subscriptionID}`);
      return;
    }

    if (sub.ack !== "auto") {
      const ackID = frame.headers["ack"];
      if (ackID) {
        this.send({ command: "ACK", headers: { id: ackID } });
      }
    }

    if (sub.destination === "/user/queue/errors") {
      this.logErrorPayload(frame.body || "");
      sub.handler(frame);
      return;
    }

    this.logEventPayload(frame.body || "");
    sub.handler(frame);
  }

  private send(frame: Frame) {
    if (!this.connected && frame.command !== "CONNECT") {
      this.pendingFrames.push(frame);
      return;
    }
    this.sendImmediately(frame);
  }

  private sendImmediately(frame: Frame) {
    if (!this.socket) return;
    const compiled = compileFrame(frame);
    this.log(`>> ${frame.command}`);
    this.socket.send(compiled);
  }

  private flushPending() {
    const queued = [...this.pendingFrames];
    this.pendingFrames = [];
    for (const frame of queued) {
      this.sendImmediately(frame);
    }
  }

  private logEventPayload(raw: string) {
    try {
      const parsed = JSON.parse(raw) as Partial<EventEnvelope>;
      if (typeof parsed.type !== "string" || !("resource" in parsed)) {
        this.log(`Invalid STOMP-X event envelope: ${raw}`);
        return;
      }
      this.log(`Event ${parsed.type}: ${JSON.stringify(parsed.resource)}`);
    } catch {
      this.log(`Non-JSON MESSAGE body: ${raw}`);
    }
  }

  private logErrorPayload(raw: string) {
    try {
      const parsed = JSON.parse(raw) as Partial<ErrorPayload>;
      if (!parsed.error || !parsed.message || !parsed.timestamp) {
        this.log(`Malformed error payload: ${raw}`);
        return;
      }
      let line = `Error ${parsed.error}: ${parsed.message}`;
      if (parsed.coolOffDuration) {
        line += ` (coolOff=${parsed.coolOffDuration})`;
      }
      this.log(line);
    } catch {
      this.log(`Non-JSON error payload: ${raw}`);
    }
  }

  private newReceipt(): string {
    return `receipt-${crypto.randomUUID()}`;
  }

  hasSubscriptionDestination(destination: string): boolean {
    for (const sub of this.subscriptions.values()) {
      if (sub.destination === destination) {
        return true;
      }
    }
    return false;
  }
}

function splitFrames(payload: string): string[] {
  const bytes = new TextEncoder().encode(payload);
  const decoder = new TextDecoder();
  const frames: string[] = [];
  let i = 0;

  while (i < bytes.length) {
    while (i < bytes.length && (bytes[i] === 0x00 || bytes[i] === 0x0a || bytes[i] === 0x0d)) {
      i += 1;
    }
    if (i >= bytes.length) break;

    const headerBoundary = findHeaderBoundary(bytes, i);
    if (headerBoundary < 0) break;
    const bodyStart = headerBoundary + 2;
    const headerBytes = bytes.slice(i, headerBoundary);
    const contentLength = contentLengthFromHeader(headerBytes, decoder);

    let frameEnd = -1;
    if (contentLength !== undefined) {
      const bodyEnd = bodyStart + contentLength;
      if (bodyEnd > bytes.length) break;
      frameEnd = bodyEnd;
    } else {
      const nullIdx = indexOfByte(bytes, 0x00, bodyStart);
      if (nullIdx < 0) break;
      frameEnd = nullIdx;
    }

    frames.push(decoder.decode(bytes.slice(i, frameEnd)));
    i = frameEnd;
    if (i < bytes.length && bytes[i] === 0x00) {
      i += 1;
    }
  }

  return frames;
}

function findHeaderBoundary(bytes: Uint8Array, from: number): number {
  for (let i = from; i + 1 < bytes.length; i += 1) {
    if (bytes[i] === 0x0a && bytes[i + 1] === 0x0a) {
      return i;
    }
  }
  return -1;
}

function contentLengthFromHeader(headerBytes: Uint8Array, decoder: TextDecoder): number | undefined {
  const header = decoder.decode(headerBytes);
  const lines = header.split("\n");
  for (const line of lines.slice(1)) {
    const idx = line.indexOf(":");
    if (idx < 0) continue;
    const key = decodeHeaderToken(line.slice(0, idx).trim());
    if (key !== "content-length") continue;
    const value = decodeHeaderToken(line.slice(idx + 1)).trim();
    const parsed = Number.parseInt(value, 10);
    if (!Number.isFinite(parsed) || parsed < 0) {
      return undefined;
    }
    return parsed;
  }
  return undefined;
}

function indexOfByte(bytes: Uint8Array, target: number, from: number): number {
  for (let i = from; i < bytes.length; i += 1) {
    if (bytes[i] === target) return i;
  }
  return -1;
}

function parseFrame(raw: string): Frame {
  const [headerPart, bodyPart = ""] = raw.split("\n\n", 2);
  const lines = headerPart.split("\n");
  const command = (lines.shift() || "").trim();
  const headers: FrameHeaders = {};

  for (const line of lines) {
    const idx = line.indexOf(":");
    if (idx < 0) continue;
    const key = decodeHeaderToken(line.slice(0, idx).trim());
    const value = decodeHeaderToken(line.slice(idx + 1));
    headers[key] = value;
  }

  let body = bodyPart;
  const contentLength = Number.parseInt(headers["content-length"] || "", 10);
  if (Number.isFinite(contentLength) && contentLength >= 0 && contentLength <= body.length) {
    body = body.slice(0, contentLength);
  }

  return { command, headers, body };
}

function compileFrame(frame: Frame): string {
  let out = `${frame.command}\n`;
  for (const [key, value] of Object.entries(frame.headers)) {
    out += `${encodeHeaderToken(key)}:${encodeHeaderToken(value)}\n`;
  }
  out += "\n";
  if (frame.body) {
    out += frame.body;
  }
  out += "\u0000";
  return out;
}

function encodeHeaderToken(value: string): string {
  return value
    .replace(/\\/g, "\\\\")
    .replace(/\n/g, "\\n")
    .replace(/\r/g, "\\r")
    .replace(/:/g, "\\c");
}

function decodeHeaderToken(value: string): string {
  return value
    .replace(/\\r/g, "\r")
    .replace(/\\n/g, "\n")
    .replace(/\\c/g, ":")
    .replace(/\\\\/g, "\\");
}

function byteLength(value: string): number {
  return new TextEncoder().encode(value).length;
}

const logEl = document.getElementById("log")!;
const wsUrl = document.getElementById("wsUrl") as HTMLInputElement;
const user = document.getElementById("user") as HTMLInputElement;
const channelName = document.getElementById("channelName") as HTMLInputElement;
const channelId = document.getElementById("channelId") as HTMLInputElement;
const messageBody = document.getElementById("messageBody") as HTMLTextAreaElement;
const cursorStart = document.getElementById("cursorStart") as HTMLInputElement;
const cursorNext = document.getElementById("cursorNext") as HTMLInputElement;
const cursorRelation = document.getElementById("cursorRelation") as HTMLInputElement;

const connectBtn = document.getElementById("connectBtn") as HTMLButtonElement;
const disconnectBtn = document.getElementById("disconnectBtn") as HTMLButtonElement;
const relayUserBtn = document.getElementById("relayUserBtn") as HTMLButtonElement;
const relayChannelsBtn = document.getElementById("relayChannelsBtn") as HTMLButtonElement;
const createChannelBtn = document.getElementById("createChannelBtn") as HTMLButtonElement;
const relayChannelBtn = document.getElementById("relayChannelBtn") as HTMLButtonElement;
const subscribeMessagesBtn = document.getElementById("subscribeMessagesBtn") as HTMLButtonElement;
const relayMessagesPageBtn = document.getElementById("relayMessagesPageBtn") as HTMLButtonElement;
const relayMessagesCountBtn = document.getElementById("relayMessagesCountBtn") as HTMLButtonElement;
const relayMessagesCursorBtn = document.getElementById("relayMessagesCursorBtn") as HTMLButtonElement;
const sendMessageBtn = document.getElementById("sendMessageBtn") as HTMLButtonElement;

const client = new StompXClient(log);
let activeMessageSubscription: string | undefined;

connectBtn.onclick = () => {
  client.connect(wsUrl.value, user.value);

  if (!client.hasSubscriptionDestination("/user/queue/errors")) {
    client.subscribe("/user/queue/errors", (frame) => {
      log(`Error frame payload: ${frame.body || ""}`);
    });
  }

  if (!client.hasSubscriptionDestination("/topic/channels")) {
    client.subscribe("/topic/channels", (frame) => {
      log(`Channel frame payload: ${frame.body || ""}`);
    });
  }
};

disconnectBtn.onclick = () => {
  client.disconnect();
};

relayUserBtn.onclick = () => {
  client.relay("/application/user.relay", (frame) => {
    log(`User relay payload: ${frame.body || ""}`);
  });
};

relayChannelsBtn.onclick = () => {
  client.relay("/application/channels.relay.page.0.size.5.sort.id,asc", (frame) => {
    log(`Channels relay payload: ${frame.body || ""}`);
  });
};

createChannelBtn.onclick = () => {
  client.sendJson("/application/channels.create", { name: channelName.value });
};

relayChannelBtn.onclick = () => {
  const id = channelId.value.trim();
  if (!id) return;
  client.relay(`/application/channels/${id}.relay`, (frame) => {
    log(`Channel relay payload: ${frame.body || ""}`);
  });
};

subscribeMessagesBtn.onclick = () => {
  const id = channelId.value.trim();
  if (!id) return;

  if (activeMessageSubscription) {
    client.unsubscribe(activeMessageSubscription);
  }

  activeMessageSubscription = client.subscribe(`/topic/channels/${id}.messages`, (frame) => {
    log(`Message event payload: ${frame.body || ""}`);
  });
};

relayMessagesPageBtn.onclick = () => {
  const id = channelId.value.trim();
  if (!id) return;
  client.relay(`/application/channels/${id}.messages.relay.page.0.size.10.sort.id,asc`, (frame) => {
    log(`Messages relay payload: ${frame.body || ""}`);
  });
};

relayMessagesCountBtn.onclick = () => {
  const id = channelId.value.trim();
  if (!id) return;
  client.relay(`/application/channels/${id}.messages.count.relay`, (frame) => {
    log(`Messages count payload: ${frame.body || ""}`);
  });
};

relayMessagesCursorBtn.onclick = () => {
  const id = channelId.value.trim();
  if (!id) return;

  const start = cursorStart.value.trim();
  const next = cursorNext.value.trim();
  const relation = (cursorRelation.value.trim() || "NEXT").toUpperCase();

  client.relay(
    `/application/channels/${id}.messages.relay.start.${start}.next.${next}.size.5.relation.${relation}`,
    (frame) => {
      log(`Cursor relay payload: ${frame.body || ""}`);
    }
  );
};

sendMessageBtn.onclick = () => {
  const id = channelId.value.trim();
  if (!id) return;
  client.sendJson(`/application/channels/${id}.messages.create`, { body: messageBody.value });
};

function log(msg: string) {
  const line = document.createElement("div");
  line.textContent = `[${new Date().toLocaleTimeString()}] ${msg}`;
  logEl.appendChild(line);
  logEl.scrollTop = logEl.scrollHeight;
}
