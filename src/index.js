import { DurableObject } from "cloudflare:workers";

const API_VERSION = "1.0.1";
const ROOM_TTL_MS = 12 * 60 * 60 * 1000;
const TICKET_TTL_MS = 60 * 1000;
const MAX_PARTICIPANTS = 4;
const MAX_CHAT_LENGTH = 2000;
const MAX_SIGNAL_BYTES = 12000;
const MAX_FILE_SIZE = 512 * 1024 * 1024;

export default {
  async fetch(request, env) {
    const url = new URL(request.url);

    if (request.method === "OPTIONS") {
      return new Response(null, { status: 204, headers: corsHeaders() });
    }

    if (request.method === "GET" && (url.pathname === "/" || url.pathname === "/health")) {
      return json({
        ok: true,
        service: "VOICE Network",
        role: "signaling-and-room-coordination",
        version: API_VERSION,
        transport: "websocket-signaling; direct-udp-client; optional-cloudflare-turn",
        audioRelay: false,
        fileRelay: false,
        maxParticipants: MAX_PARTICIPANTS,
        timestamp: new Date().toISOString(),
      });
    }

    if (request.method === "GET" && url.pathname === "/api/info") {
      return json({
        ok: true,
        service: "VOICE Network",
        apiVersion: API_VERSION,
        roomTokenFormat: "VC1-<32 hex room id>-<43 base64url secret chars>",
        maxParticipants: MAX_PARTICIPANTS,
        websocketPath: "/api/rooms/{roomId}/ws?ticket={one-time-ticket}",
        routes: [
          "POST /api/rooms/create",
          "POST /api/rooms/join",
          "POST /api/rooms/{roomId}/close",
          "POST /api/rooms/{roomId}/turn-credentials",
          "GET /api/rooms/{roomId}/ws?ticket=...",
        ],
      });
    }

    try {
      if (request.method === "POST" && url.pathname === "/api/rooms/create") {
        return await createRoom(request, env, url);
      }

      if (request.method === "POST" && url.pathname === "/api/rooms/join") {
        return await joinRoom(request, env, url);
      }

      const roomMatch = url.pathname.match(/^\/api\/rooms\/([a-f0-9]{32})(?:\/(ws|close|turn-credentials))?$/i);
      if (roomMatch) {
        const roomId = roomMatch[1].toLowerCase();
        const action = roomMatch[2] || "status";
        const stub = getRoomStub(env, roomId);

        if (action === "ws" && request.method === "GET") {
          if (request.headers.get("Upgrade")?.toLowerCase() !== "websocket") {
            return error("websocket_upgrade_required", "Se requiere una conexión WebSocket.", 426);
          }
          const ticket = url.searchParams.get("ticket");
          if (!ticket || ticket.length > 128) return error("ticket_required", "Falta el ticket de conexión.", 400);
          const internalRequest = new Request(
            "https://room.internal/ws?ticket=" + encodeURIComponent(ticket),
            request
          );
          return stub.fetch(internalRequest);
        }

        if (action === "close" && request.method === "POST") {
          const body = await readJson(request);
          if (!body.ownerKey) return error("owner_key_required", "Falta la clave administrativa de la sala.", 400);
          return stub.fetch("https://room.internal/internal/close", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ ownerKey: String(body.ownerKey) }),
          });
        }

        if (action === "turn-credentials" && request.method === "POST") {
          return await turnCredentials(request, env, stub);
        }

        if (action === "status" && request.method === "GET") {
          return error("authentication_required", "El estado de la sala se consulta después de autenticar el participante.", 401);
        }
      }

      return error("not_found", "Ruta no encontrada. Consulta GET /api/info.", 404);
    } catch (err) {
      if (err && err.statusCode) return error(err.code || "bad_request", err.message, err.statusCode);
      console.error("VOICE Network request failed", err && err.stack ? err.stack : String(err));
      return error("internal_error", "Error interno del servicio VOICE Network.", 500);
    }
  },
};

export class RoomDurableObject extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
  }

  async fetch(request) {
    const url = new URL(request.url);

    if (request.method === "POST" && url.pathname === "/internal/create") {
      return this.createRoom(await request.json());
    }
    if (request.method === "POST" && url.pathname === "/internal/join") {
      return this.joinRoom(await request.json());
    }
    if (request.method === "POST" && url.pathname === "/internal/authorize") {
      return this.authorizeRoom(await request.json());
    }
    if (request.method === "POST" && url.pathname === "/internal/close") {
      return this.closeRoom(await request.json());
    }
    if (request.method === "GET" && url.pathname === "/ws") {
      return this.openWebSocket(request, url);
    }
    return error("not_found", "Ruta interna no encontrada.", 404);
  }

  async createRoom(input) {
    const existing = await this.ctx.storage.get("room");
    if (existing && !existing.closed && existing.expiresAt > Date.now()) {
      return error("room_already_exists", "Esta sala ya existe.", 409);
    }

    const now = Date.now();
    const host = {
      id: input.playerId,
      nickname: cleanNickname(input.nickname),
      host: true,
      connected: false,
      muted: false,
      activity: "",
      joinedAt: now,
    };
    const room = {
      id: input.roomId,
      inviteHash: input.inviteHash,
      ownerHash: input.ownerHash,
      createdAt: now,
      expiresAt: now + ROOM_TTL_MS,
      closed: false,
      participants: [host],
      history: [],
      pendingTickets: {},
      failedAttempts: {},
    };

    const ticketHash = await sha256Hex(input.ticket);
    room.pendingTickets[ticketHash] = { playerId: host.id, expiresAt: now + TICKET_TTL_MS };
    await this.ctx.storage.put("room", room);

    return json({ ok: true, playerId: host.id, ticket: input.ticket, expiresAt: room.expiresAt });
  }

  async joinRoom(input) {
    return this.ctx.blockConcurrencyWhile(() => this.joinRoomAtomic(input));
  }

  async joinRoomAtomic(input) {
    const room = await this.ctx.storage.get("room");
    if (!room || room.closed || room.expiresAt <= Date.now()) {
      return error("room_not_found", "La sala no existe o ha caducado.", 404);
    }

    const now = Date.now();
    cleanupPending(room, now);

    const ip = String(input.clientIp || "unknown").slice(0, 64);
    const attempts = room.failedAttempts[ip] || { count: 0, since: now };
    if (now - attempts.since > 5 * 60 * 1000) {
      attempts.count = 0;
      attempts.since = now;
    }
    if (attempts.count >= 15) {
      await this.ctx.storage.put("room", room);
      return error("rate_limited", "Demasiados intentos. Espera unos minutos.", 429);
    }

    if (!constantTimeEqual(room.inviteHash, input.inviteHash)) {
      attempts.count += 1;
      room.failedAttempts[ip] = attempts;
      const attemptIps = Object.keys(room.failedAttempts);
      if (attemptIps.length > 100) {
        const oldest = attemptIps.slice(0, attemptIps.length - 100);
        for (const oldIp of oldest) delete room.failedAttempts[oldIp];
      }
      await this.ctx.storage.put("room", room);
      return error("invalid_token", "El token no es válido.", 401);
    }

    const existing = room.participants.find(p => p.id === input.playerId && p.connected);
    if (existing) return error("already_joined", "Este participante ya está conectado.", 409);
    if (room.participants.length >= MAX_PARTICIPANTS) {
      await this.ctx.storage.put("room", room);
      return error("room_full", "La sala ya tiene cuatro participantes.", 409);
    }

    const participant = {
      id: input.playerId,
      nickname: cleanNickname(input.nickname),
      host: false,
      connected: false,
      muted: false,
      activity: "",
      joinedAt: now,
    };
    room.participants.push(participant);
    const ticketHash = await sha256Hex(input.ticket);
    room.pendingTickets[ticketHash] = { playerId: participant.id, expiresAt: now + TICKET_TTL_MS };
    await this.ctx.storage.put("room", room);

    return json({ ok: true, playerId: participant.id, ticket: input.ticket, expiresAt: room.expiresAt });
  }

  async authorizeRoom(input) {
    const room = await this.ctx.storage.get("room");
    if (!room || room.closed || room.expiresAt <= Date.now()) {
      return error("room_not_found", "La sala no existe o ha caducado.", 404);
    }
    if (!constantTimeEqual(room.inviteHash, input.inviteHash)) {
      return error("invalid_token", "El token no es válido.", 401);
    }
    return json({ ok: true, expiresAt: room.expiresAt });
  }

  async closeRoom(input) {
    const room = await this.ctx.storage.get("room");
    if (!room || room.closed) return json({ ok: true, closed: true });
    const ownerHash = await sha256Hex(String(input.ownerKey || ""));
    if (!constantTimeEqual(room.ownerHash, ownerHash)) {
      return error("invalid_owner_key", "No tienes permiso para cerrar esta sala.", 403);
    }
    room.closed = true;
    room.closedAt = Date.now();
    // Chat history belongs only to the active room session. Do not retain it after close.
    room.history = [];
    await this.ctx.storage.put("room", room);
    this.broadcast({ type: "chat_cleared", reason: "room_closed", timestamp: Date.now() });
    this.broadcast({ type: "room_closed", reason: "host_closed" });
    for (const ws of this.ctx.getWebSockets()) {
      try { ws.close(4001, "Room closed"); } catch (_) {}
    }
    return json({ ok: true, closed: true });
  }

  async openWebSocket(request, url) {
    return this.ctx.blockConcurrencyWhile(() => this.openWebSocketAtomic(request, url));
  }

  async openWebSocketAtomic(request, url) {
    const ticket = url.searchParams.get("ticket") || "";
    if (!ticket || ticket.length > 128) return error("ticket_required", "Falta el ticket.", 400);

    const room = await this.ctx.storage.get("room");
    if (!room || room.closed || room.expiresAt <= Date.now()) {
      return error("room_not_found", "La sala no existe o ha caducado.", 404);
    }

    cleanupPending(room, Date.now());
    const ticketHash = await sha256Hex(ticket);
    const ticketData = room.pendingTickets[ticketHash];
    if (!ticketData || ticketData.expiresAt <= Date.now()) {
      await this.ctx.storage.put("room", room);
      return error("invalid_ticket", "El ticket de conexión ya no es válido. Vuelve a unirte.", 401);
    }

    const participant = room.participants.find(p => p.id === ticketData.playerId);
    if (!participant || participant.connected) return error("participant_not_found", "El participante ya no está disponible.", 409);
    delete room.pendingTickets[ticketHash];
    participant.connected = true;
    participant.connectedAt = Date.now();
    await this.ctx.storage.put("room", room);

    const pair = new WebSocketPair();
    const client = pair[0];
    const server = pair[1];
    this.ctx.acceptWebSocket(server);
    server.serializeAttachment({ playerId: participant.id });

    try {
      server.send(JSON.stringify({
        type: "welcome",
        roomId: room.id,
        self: publicParticipant(participant),
        participants: room.participants.filter(p => p.connected).map(publicParticipant),
        history: room.history.slice(-50),
        serverTime: Date.now(),
      }));
    } catch (_) {}

    this.broadcast({ type: "participant_joined", participant: publicParticipant(participant) }, server);
    this.broadcastParticipants();
    return new Response(null, { status: 101, webSocket: client });
  }

  async webSocketMessage(ws, message) {
    const attachment = ws.deserializeAttachment() || {};
    const playerId = attachment.playerId;
    if (!playerId) return;

    let text;
    if (typeof message === "string") text = message;
    else if (message instanceof ArrayBuffer) text = new TextDecoder().decode(message);
    else return;
    if (text.length > 16000) {
      this.send(ws, { type: "error", code: "message_too_large" });
      return;
    }

    let data;
    try { data = JSON.parse(text); } catch (_) {
      this.send(ws, { type: "error", code: "invalid_json" });
      return;
    }
    if (!data || typeof data.type !== "string") return;

    const room = await this.ctx.storage.get("room");
    if (!room || room.closed) return;
    const participant = room.participants.find(p => p.id === playerId && p.connected);
    if (!participant) return;

    if (data.type === "ping") {
      this.send(ws, { type: "pong", time: Date.now(), echo: data.time || null });
      return;
    }

    if (data.type === "chat") {
      const chatText = cleanText(data.text, MAX_CHAT_LENGTH);
      if (!chatText) return;
      const entry = {
        type: "chat",
        messageId: randomHex(8),
        playerId: participant.id,
        nickname: participant.nickname,
        text: chatText,
        timestamp: Date.now(),
      };
      room.history.push(entry);
      if (room.history.length > 100) room.history = room.history.slice(-100);
      await this.ctx.storage.put("room", room);
      this.broadcast(entry);
      return;
    }

    if (data.type === "signal") {
      const targetId = String(data.to || "");
      const payloadText = JSON.stringify(data.payload ?? null);
      if (!targetId || payloadText.length > MAX_SIGNAL_BYTES) return;
      this.sendToParticipant(targetId, {
        type: "signal",
        from: participant.id,
        fromName: participant.nickname,
        payload: data.payload ?? null,
        timestamp: Date.now(),
      });
      return;
    }

    if (data.type === "mic") {
      participant.muted = !!data.muted;
      await this.ctx.storage.put("room", room);
      this.broadcast({ type: "mic_state", playerId, nickname: participant.nickname, muted: participant.muted });
      this.broadcastParticipants();
      return;
    }

    if (data.type === "activity") {
      participant.activity = cleanText(data.title, 160);
      await this.ctx.storage.put("room", room);
      this.broadcast({ type: "activity", playerId, nickname: participant.nickname, title: participant.activity });
      return;
    }

    if (data.type === "file_offer") {
      const targetId = String(data.to || "");
      const transferId = cleanText(data.transferId, 80);
      const name = cleanText(data.name, 180);
      const size = Number(data.size);
      if (!targetId || !transferId || !name || !Number.isSafeInteger(size) || size < 0 || size > MAX_FILE_SIZE) return;
      this.sendToParticipant(targetId, {
        type: "file_offer",
        from: playerId,
        fromName: participant.nickname,
        transferId,
        name,
        size,
        timestamp: Date.now(),
      });
      return;
    }

    if (data.type === "file_response" || data.type === "file_cancel") {
      const targetId = String(data.to || "");
      const transferId = cleanText(data.transferId, 80);
      if (!targetId || !transferId) return;
      this.sendToParticipant(targetId, {
        type: data.type,
        from: playerId,
        fromName: participant.nickname,
        transferId,
        accepted: data.type === "file_response" ? !!data.accepted : undefined,
        reason: data.type === "file_cancel" ? cleanText(data.reason, 100) : undefined,
      });
      return;
    }

    this.send(ws, { type: "error", code: "unknown_message_type" });
  }

  async webSocketClose(ws, code, reason) {
    await this.removeParticipant(ws);
    if (code >= 1000 && code < 5000 && ![1004, 1005, 1006, 1015].includes(code)) {
      try { ws.close(code, reason); } catch (_) {}
    }
  }

  async webSocketError(ws) {
    await this.removeParticipant(ws);
  }

  async removeParticipant(ws) {
    const attachment = ws.deserializeAttachment() || {};
    const playerId = attachment.playerId;
    if (!playerId) return;
    const room = await this.ctx.storage.get("room");
    if (!room) return;
    const index = room.participants.findIndex(p => p.id === playerId);
    if (index < 0) return;
    const removed = room.participants[index];
    room.participants.splice(index, 1);
    // A participant leaving ends the current chat session for everyone still in the room.
    // Clear persisted history as well so a later rejoin cannot replay stale messages.
    room.history = [];
    await this.ctx.storage.put("room", room);
    if (!room.closed) {
      this.broadcast({ type: "chat_cleared", reason: "participant_left", playerId, nickname: removed.nickname, timestamp: Date.now() });
    }
    this.broadcast({ type: "participant_left", playerId, nickname: removed.nickname, timestamp: Date.now() });
    this.broadcastParticipants();
  }

  broadcastParticipants() {
    this.ctx.storage.get("room").then(room => {
      if (!room) return;
      this.broadcast({
        type: "participants",
        count: room.participants.filter(p => p.connected).length,
        max: MAX_PARTICIPANTS,
        participants: room.participants.filter(p => p.connected).map(publicParticipant),
      });
    }).catch(() => {});
  }

  broadcast(payload, except) {
    const encoded = JSON.stringify(payload);
    for (const ws of this.ctx.getWebSockets()) {
      if (except && ws === except) continue;
      try { ws.send(encoded); } catch (_) {}
    }
  }

  sendToParticipant(playerId, payload) {
    const encoded = JSON.stringify(payload);
    for (const ws of this.ctx.getWebSockets()) {
      const attachment = ws.deserializeAttachment() || {};
      if (attachment.playerId === playerId) {
        try { ws.send(encoded); } catch (_) {}
      }
    }
  }

  send(ws, payload) {
    try { ws.send(JSON.stringify(payload)); } catch (_) {}
  }
}

async function createRoom(request, env, url) {
  const body = await readJson(request);
  const nickname = cleanNickname(body.nickname);
  const roomId = randomHex(16);
  const tokenSecret = randomBytes(32);
  const token = "VC1-" + roomId + "-" + base64Url(tokenSecret);
  const inviteHash = await sha256HexBytes(tokenSecret);
  const ownerKey = base64Url(randomBytes(32));
  const ownerHash = await sha256Hex(ownerKey);
  const playerId = randomHex(8);
  const ticket = base64Url(randomBytes(32));

  const stub = getRoomStub(env, roomId);
  const response = await stub.fetch("https://room.internal/internal/create", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ roomId, nickname, inviteHash, ownerHash, playerId, ticket }),
  });
  const result = await response.json();
  if (!response.ok || !result.ok) return json(result, response.status);

  const wsUrl = makeWebSocketUrl(url, roomId, ticket);
  return json({
    ok: true,
    roomId,
    token,
    ownerKey,
    playerId,
    ticket,
    wsUrl,
    maxParticipants: MAX_PARTICIPANTS,
    expiresAt: result.expiresAt,
    note: "Guarda el ownerKey de forma privada. Comparte solamente el token de invitación.",
  }, 201);
}

async function joinRoom(request, env, url) {
  const body = await readJson(request);
  const parsed = parseInviteToken(body.token);
  if (!parsed) return error("invalid_token_format", "El token no tiene un formato válido.", 400);
  const nickname = cleanNickname(body.nickname);
  const inviteHash = await sha256HexBytes(parsed.secretBytes);
  const playerId = randomHex(8);
  const ticket = base64Url(randomBytes(32));
  const stub = getRoomStub(env, parsed.roomId);
  const clientIp = request.headers.get("CF-Connecting-IP") || "unknown";

  const response = await stub.fetch("https://room.internal/internal/join", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ inviteHash, nickname, playerId, ticket, clientIp }),
  });
  const result = await response.json();
  if (!response.ok || !result.ok) return json(result, response.status);

  return json({
    ok: true,
    roomId: parsed.roomId,
    playerId: result.playerId,
    ticket: result.ticket,
    wsUrl: makeWebSocketUrl(url, parsed.roomId, result.ticket),
    maxParticipants: MAX_PARTICIPANTS,
    expiresAt: result.expiresAt,
  }, 200);
}

async function turnCredentials(request, env, stub) {
  if (!env.TURN_KEY_ID || !env.TURN_KEY_API_TOKEN) {
    return error("turn_not_configured", "TURN todavía no está configurado en los Secrets de este Worker.", 503);
  }
  const body = await readJson(request);
  const parsed = parseInviteToken(body.token);
  if (!parsed) return error("invalid_token_format", "El token no tiene un formato válido.", 400);
  const inviteHash = await sha256HexBytes(parsed.secretBytes);
  const authResponse = await stub.fetch("https://room.internal/internal/authorize", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ inviteHash }),
  });
  if (!authResponse.ok) return json(await authResponse.json(), authResponse.status);

  const ttl = Math.max(600, Math.min(86400, Number(body.ttl) || 3600));
  const apiUrl = "https://rtc.live.cloudflare.com/v1/turn/keys/" + encodeURIComponent(env.TURN_KEY_ID) + "/credentials/generate-ice-servers";
  const turnResponse = await fetch(apiUrl, {
    method: "POST",
    headers: {
      "Authorization": "Bearer " + env.TURN_KEY_API_TOKEN,
      "Content-Type": "application/json",
    },
    body: JSON.stringify({ ttl }),
  });
  const text = await turnResponse.text();
  if (!turnResponse.ok) {
    console.error("Cloudflare TURN credential generation failed", turnResponse.status, text.slice(0, 500));
    return error("turn_credentials_failed", "Cloudflare no pudo generar las credenciales TURN.", 502);
  }
  let data;
  try { data = JSON.parse(text); } catch (_) { return error("turn_invalid_response", "Respuesta TURN no válida.", 502); }
  return json({ ok: true, ...data, ttl });
}

function getRoomStub(env, roomId) {
  if (!env.ROOMS) throw new Error("Falta la binding Durable Object ROOMS. Despliega con wrangler.jsonc.");
  const id = env.ROOMS.idFromName(roomId);
  return env.ROOMS.get(id);
}

async function readJson(request) {
  const length = Number(request.headers.get("Content-Length") || 0);
  if (length > 32768) throw httpError(413, "body_too_large", "El cuerpo de la solicitud es demasiado grande.");
  const text = await request.text();
  if (text.length > 32768) throw httpError(413, "body_too_large", "El cuerpo de la solicitud es demasiado grande.");
  try { return text ? JSON.parse(text) : {}; }
  catch (_) { throw httpError(400, "invalid_json", "El cuerpo JSON no es válido."); }
}

function httpError(statusCode, code, message) {
  const err = new Error(message);
  err.statusCode = statusCode;
  err.code = code;
  return err;
}

function parseInviteToken(value) {
  if (typeof value !== "string") return null;
  const normalized = value.trim().replace(/\s+/g, "");
  const match = normalized.match(/^VC1-([a-f0-9]{32})-([A-Za-z0-9_-]{43})$/i);
  if (!match) return null;
  try {
    const secretBytes = fromBase64Url(match[2]);
    if (secretBytes.length !== 32) return null;
    return { roomId: match[1].toLowerCase(), secretBytes };
  } catch (_) { return null; }
}

function cleanupPending(room, now) {
  for (const [hash, ticket] of Object.entries(room.pendingTickets || {})) {
    if (!ticket || ticket.expiresAt <= now) {
      delete room.pendingTickets[hash];
      room.participants = room.participants.filter(p => p.id !== (ticket && ticket.playerId));
    }
  }
}

function publicParticipant(p) {
  return {
    id: p.id,
    nickname: p.nickname,
    host: !!p.host,
    muted: !!p.muted,
    activity: p.activity || "",
    connected: !!p.connected,
  };
}

function cleanNickname(value) {
  const name = String(value || "Invitado").replace(/[\u0000-\u001F\u007F]/g, "").trim().slice(0, 24);
  return name || "Invitado";
}

function cleanText(value, maxLength) {
  return String(value || "").replace(/[\u0000-\u0008\u000B\u000C\u000E-\u001F\u007F]/g, "").trim().slice(0, maxLength);
}

function randomBytes(length) {
  const out = new Uint8Array(length);
  crypto.getRandomValues(out);
  return out;
}

function randomHex(lengthBytes) {
  return Array.from(randomBytes(lengthBytes), b => b.toString(16).padStart(2, "0")).join("");
}

function base64Url(bytes) {
  let binary = "";
  for (let i = 0; i < bytes.length; i++) binary += String.fromCharCode(bytes[i]);
  return btoa(binary).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/g, "");
}

function fromBase64Url(value) {
  const normalized = value.replace(/-/g, "+").replace(/_/g, "/");
  const binary = atob(normalized + "=".repeat((4 - normalized.length % 4) % 4));
  const out = new Uint8Array(binary.length);
  for (let i = 0; i < binary.length; i++) out[i] = binary.charCodeAt(i);
  return out;
}

async function sha256Hex(value) {
  return sha256HexBytes(new TextEncoder().encode(value));
}

async function sha256HexBytes(bytes) {
  const digest = await crypto.subtle.digest("SHA-256", bytes);
  return Array.from(new Uint8Array(digest), b => b.toString(16).padStart(2, "0")).join("");
}

function constantTimeEqual(a, b) {
  if (typeof a !== "string" || typeof b !== "string" || a.length !== b.length) return false;
  let difference = 0;
  for (let i = 0; i < a.length; i++) difference |= a.charCodeAt(i) ^ b.charCodeAt(i);
  return difference === 0;
}

function makeWebSocketUrl(requestUrl, roomId, ticket) {
  const base = new URL(requestUrl);
  base.protocol = base.protocol === "https:" ? "wss:" : "ws:";
  base.pathname = "/api/rooms/" + roomId + "/ws";
  base.search = "?ticket=" + encodeURIComponent(ticket);
  return base.toString();
}

function json(data, status = 200) {
  return new Response(JSON.stringify(data), {
    status,
    headers: {
      "Content-Type": "application/json; charset=utf-8",
      "Cache-Control": "no-store",
      ...corsHeaders(),
    },
  });
}

function error(code, message, status) {
  return json({ ok: false, error: code, message }, status);
}

function corsHeaders() {
  return {
    "Access-Control-Allow-Origin": "*",
    "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
    "Access-Control-Allow-Headers": "Content-Type, Authorization",
    "Access-Control-Max-Age": "86400",
  };
}
