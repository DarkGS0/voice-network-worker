import { DurableObject } from "cloudflare:workers";

const API_VERSION = "1.1.0";
const ROOM_TTL_MS = 12 * 60 * 60 * 1000;
const TICKET_TTL_MS = 60 * 1000;
const RECONNECT_GRACE_MS = 45 * 1000;
const HEARTBEAT_TIMEOUT_MS = 35 * 1000;
const MAX_PARTICIPANTS = 4;
const MAX_CHAT_LENGTH = 4096;
const MAX_SIGNAL_BYTES = 12000;
const MAX_CHAT_RATE = 12;
const MAX_TYPING_RATE = 8;
const CHAT_RATE_WINDOW_MS = 10000;
const MAX_WS_MESSAGES_PER_WINDOW = 100;
const WS_RATE_WINDOW_MS = 10000;
const JOIN_PROOF_TIMEOUT_MS = 30000;
const MAX_PENDING_UNVERIFIED = 1;
const MAX_CREATE_PER_IP = 12;
const CREATE_RATE_WINDOW_MS = 10 * 60 * 1000;

export default {
  async fetch(request, env) {
    const url = new URL(request.url);

    if (request.method === "OPTIONS") {
      return new Response(null, { status: 204, headers: corsHeaders() });
    }

    if (request.method === "GET" && (url.pathname === "/" || url.pathname === "/health")) {
      return json({
        ok: true,
        service: "Encoder & Decoder Chat Network",
        role: "signaling-and-room-coordination",
        version: API_VERSION,
        transport: "websocket-signaling; direct-udp-client",
        audioRelay: false,
        fileRelay: false,
        maxParticipants: MAX_PARTICIPANTS,
        timestamp: new Date().toISOString(),
      });
    }

    if (request.method === "GET" && url.pathname === "/api/info") {
      return json({
        ok: true,
        service: "Encoder & Decoder Chat Network",
        apiVersion: API_VERSION,
        roomTokenFormat: "12 decimal digits; room locator only. The 256-bit room secret remains client-side and is delivered in an RSA-OAEP encrypted key envelope.",
        maxParticipants: MAX_PARTICIPANTS,
        websocketPath: "/api/rooms/{roomId}/ws?ticket={one-time-ticket}",
        routes: [
          "POST /api/rooms/create",
          "POST /api/rooms/join",
          "POST /api/rooms/{roomId}/close",
          "POST /api/rooms/{roomId}/resume",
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

      const roomMatch = url.pathname.match(/^\/api\/rooms\/([a-f0-9]{32})(?:\/(ws|close|resume))?$/i);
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
          const closeResponse = await stub.fetch("https://room.internal/internal/close", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ ownerKey: String(body.ownerKey) }),
          });
          if (closeResponse.ok) {
            const inviteCode = String(body.inviteCode || "");
            if (/^\d{12}$/.test(inviteCode)) {
              const directory = env.ROOMS.get(env.ROOMS.idFromName("global-create-rate"));
              await directory.fetch("https://room.internal/internal/release-invite-code", {
                method: "POST",
                headers: { "Content-Type": "application/json" },
                body: JSON.stringify({ inviteCode, roomId }),
              });
            }
          }
          return closeResponse;
        }

        if (action === "resume" && request.method === "POST") {
          const body = await readJson(request);
          const playerId = String(body.playerId || "");
          const resumeToken = String(body.resumeToken || "");
          const clientIp = cleanClientIp(request.headers.get("CF-Connecting-IP"));
          if (!/^[a-f0-9]{16}$/.test(playerId) || !/^[A-Za-z0-9_-]{43}$/.test(resumeToken))
            return error("invalid_resume_credentials", "La sesión de recuperación no es válida.", 400);
          const response = await stub.fetch("https://room.internal/internal/resume", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ playerId, resumeToken, clientIp }),
          });
          const result = await response.json();
          if (!response.ok || !result.ok) return json(result, response.status);
          return json({
            ok: true,
            apiVersion: API_VERSION,
            roomId,
            playerId,
            ticket: result.ticket,
            wsUrl: makeWebSocketUrl(url, roomId, result.ticket),
            expiresAt: result.expiresAt,
          });
        }

        if (action === "status" && request.method === "GET") {
          return error("authentication_required", "El estado de la sala se consulta después de autenticar el participante.", 401);
        }
      }

      return error("not_found", "Ruta no encontrada. Consulta GET /api/info.", 404);
    } catch (err) {
      if (err && err.statusCode) return error(err.code || "bad_request", err.message, err.statusCode);
      console.error("Encoder & Decoder Chat Network request failed", err && err.stack ? err.stack : String(err));
      return error("internal_error", "Error interno del servicio Encoder & Decoder Chat Network.", 500);
    }
  },
};

export class RoomDurableObject extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.messageRates = new Map();
  }

  async fetch(request) {
    const url = new URL(request.url);

    if (request.method === "POST" && url.pathname === "/internal/create") {
      return this.createRoom(await request.json());
    }
    if (request.method === "POST" && url.pathname === "/internal/join") {
      return this.joinRoom(await request.json());
    }
    if (request.method === "POST" && url.pathname === "/internal/resume") {
      return this.resumeRoom(await request.json());
    }
    if (request.method === "POST" && url.pathname === "/internal/create-rate") {
      return this.checkCreateRate(await request.json());
    }
    if (request.method === "POST" && url.pathname === "/internal/register-invite-code") {
      return this.registerInviteCode(await request.json());
    }
    if (request.method === "POST" && url.pathname === "/internal/resolve-invite-code") {
      return this.resolveInviteCode(await request.json());
    }
    if (request.method === "POST" && url.pathname === "/internal/release-invite-code") {
      return this.releaseInviteCode(await request.json());
    }
    if (request.method === "POST" && url.pathname === "/internal/close") {
      return this.closeRoom(await request.json());
    }
    if (request.method === "GET" && url.pathname === "/ws") {
      return this.openWebSocket(request, url);
    }
    return error("not_found", "Ruta interna no encontrada.", 404);
  }

  async checkCreateRate(input) {
    return this.ctx.blockConcurrencyWhile(async () => {
      const now = Date.now();
      const ip = cleanClientIp(input.clientIp);
      const rates = (await this.ctx.storage.get("createRates")) || {};
      let entry = rates[ip];
      if (!entry || now - entry.startedAt >= CREATE_RATE_WINDOW_MS) {
        entry = { startedAt: now, count: 0 };
      }
      if (entry.count >= MAX_CREATE_PER_IP) {
        await this.ctx.storage.put("createRates", pruneCreateRates(rates, now));
        return error("create_rate_limited", "Se crearon demasiadas salas desde esta conexión. Espera unos minutos.", 429);
      }
      entry.count++;
      rates[ip] = entry;
      await this.ctx.storage.put("createRates", pruneCreateRates(rates, now));
      return json({ ok: true });
    });
  }

  async registerInviteCode(input) {
    return this.ctx.blockConcurrencyWhile(async () => {
      const code = String(input.inviteCode || "");
      const roomId = String(input.roomId || "").toLowerCase();
      const expiresAt = Number(input.expiresAt || 0);
      if (!/^\d{12}$/.test(code) || !/^[a-f0-9]{32}$/.test(roomId) || !Number.isFinite(expiresAt) || expiresAt <= Date.now())
        return error("invalid_invite_registration", "No se pudo registrar el código de invitación.", 400);

      const now = Date.now();
      const codes = (await this.ctx.storage.get("inviteCodes")) || {};
      for (const [oldCode, entry] of Object.entries(codes)) {
        if (!entry || entry.expiresAt <= now) delete codes[oldCode];
      }
      const existing = codes[code];
      if (existing && existing.expiresAt > now) {
        await this.ctx.storage.put("inviteCodes", codes);
        return json({ ok: true, registered: false });
      }
      codes[code] = { roomId, expiresAt };
      const keys = Object.keys(codes);
      if (keys.length > 50000) {
        keys.sort((a, b) => codes[a].expiresAt - codes[b].expiresAt);
        for (let i = 0; i < keys.length - 50000; i++) delete codes[keys[i]];
      }
      await this.ctx.storage.put("inviteCodes", codes);
      return json({ ok: true, registered: true });
    });
  }

  async resolveInviteCode(input) {
    return this.ctx.blockConcurrencyWhile(async () => {
      const now = Date.now();
      const ip = cleanClientIp(input.clientIp);
      const rates = (await this.ctx.storage.get("inviteLookupRates")) || {};
      let rate = rates[ip];
      if (!rate || now - rate.startedAt >= 5 * 60 * 1000) rate = { startedAt: now, count: 0 };
      if (rate.count >= 20) {
        await this.ctx.storage.put("inviteLookupRates", pruneCreateRates(rates, now));
        return error("invite_lookup_rate_limited", "Demasiados intentos. Espera unos minutos.", 429);
      }
      rate.count++;
      rates[ip] = rate;
      for (const [oldIp, entry] of Object.entries(rates)) {
        if (!entry || now - entry.startedAt >= 10 * 60 * 1000) delete rates[oldIp];
      }
      const rateKeys = Object.keys(rates);
      if (rateKeys.length > 2048) {
        rateKeys.sort((a, b) => rates[a].startedAt - rates[b].startedAt);
        for (let i = 0; i < rateKeys.length - 2048; i++) delete rates[rateKeys[i]];
      }
      await this.ctx.storage.put("inviteLookupRates", rates);

      const code = String(input.inviteCode || "");
      if (!/^\d{12}$/.test(code)) return error("invalid_invite_code", "El código debe tener 12 dígitos.", 400);
      const codes = (await this.ctx.storage.get("inviteCodes")) || {};
      const entry = codes[code];
      if (!entry || entry.expiresAt <= now) {
        if (entry) { delete codes[code]; await this.ctx.storage.put("inviteCodes", codes); }
        return error("invite_not_found", "El código no existe o ya caducó.", 404);
      }
      return json({ ok: true, roomId: entry.roomId });
    });
  }

  async releaseInviteCode(input) {
    return this.ctx.blockConcurrencyWhile(async () => {
      const code = String(input.inviteCode || "");
      const roomId = String(input.roomId || "").toLowerCase();
      if (!/^\d{12}$/.test(code) || !/^[a-f0-9]{32}$/.test(roomId)) return json({ ok: true, released: false });
      const codes = (await this.ctx.storage.get("inviteCodes")) || {};
      if (codes[code] && codes[code].roomId === roomId) {
        delete codes[code];
        await this.ctx.storage.put("inviteCodes", codes);
        return json({ ok: true, released: true });
      }
      return json({ ok: true, released: false });
    });
  }

  async createRoom(input) {
    return this.ctx.blockConcurrencyWhile(async () => {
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
        verified: true,
        muted: false,
        activity: "",
        joinedAt: now,
        lastHeartbeatAt: now,
        resumeHash: await sha256Hex(input.resumeToken),
        disconnectedAt: null,
        resumeUntil: null,
        sessionId: null,
      };
      const room = {
        id: input.roomId,
        ownerHash: input.ownerHash,
        createdAt: now,
        expiresAt: now + ROOM_TTL_MS,
        closed: false,
        participants: [host],
        history: [],
        pendingTickets: {},
        joinAttempts: {},
        resumeAttempts: {},
      };

      const ticketHash = await sha256Hex(input.ticket);
      room.pendingTickets[ticketHash] = { playerId: host.id, expiresAt: now + TICKET_TTL_MS };
      await this.ctx.storage.put("room", room);
      return json({ ok: true, playerId: host.id, ticket: input.ticket, expiresAt: room.expiresAt });
    });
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

    const ip = cleanClientIp(input.clientIp);
    const attempts = room.joinAttempts[ip] || { count: 0, since: now };
    if (now - attempts.since > 5 * 60 * 1000) {
      attempts.count = 0;
      attempts.since = now;
    }
    if (attempts.count >= 15) {
      await this.ctx.storage.put("room", room);
      return error("rate_limited", "Demasiadas solicitudes. Espera unos minutos.", 429);
    }
    attempts.count += 1;
    room.joinAttempts[ip] = attempts;
    const attemptIps = Object.keys(room.joinAttempts);
    if (attemptIps.length > 100) {
      const oldest = attemptIps.slice(0, attemptIps.length - 100);
      for (const oldIp of oldest) delete room.joinAttempts[oldIp];
    }

    const existing = room.participants.find(p => p.id === input.playerId && p.connected);
    if (existing) {
      await this.ctx.storage.put("room", room);
      return error("already_joined", "Este participante ya está conectado.", 409);
    }
    const verifiedCount = room.participants.filter(p => p.host || p.verified).length;
    const pendingCount = room.participants.filter(p => !p.host && !p.verified).length;
    if (verifiedCount >= MAX_PARTICIPANTS || pendingCount >= MAX_PENDING_UNVERIFIED) {
      await this.ctx.storage.put("room", room);
      return error("room_busy", "Ya hay una invitación pendiente de verificar. Intenta de nuevo en unos segundos.", 429);
    }

    const participant = {
      id: input.playerId,
      nickname: cleanNickname(input.nickname),
      host: false,
      connected: false,
      verified: false,
      verifyExpiresAt: now + JOIN_PROOF_TIMEOUT_MS,
      muted: false,
      activity: "",
      joinedAt: now,
      lastHeartbeatAt: now,
      resumeHash: await sha256Hex(input.resumeToken),
      keyExchangePublicKey: String(input.keyExchangePublicKey || ""),
      disconnectedAt: null,
      resumeUntil: null,
      sessionId: null,
    };
    room.participants.push(participant);
    const ticketHash = await sha256Hex(input.ticket);
    room.pendingTickets[ticketHash] = { playerId: participant.id, expiresAt: now + TICKET_TTL_MS };
    await this.ctx.storage.put("room", room);

    return json({ ok: true, playerId: participant.id, ticket: input.ticket, expiresAt: room.expiresAt });
  }

  async resumeRoom(input) {
    return this.ctx.blockConcurrencyWhile(async () => {
      const room = await this.ctx.storage.get("room");
      const now = Date.now();
      if (!room || room.closed || room.expiresAt <= now)
        return error("room_not_found", "La sala ya no está disponible.", 404);
      const playerId = String(input.playerId || "");
      const resumeToken = String(input.resumeToken || "");
      if (!/^[a-f0-9]{16}$/.test(playerId) || !/^[A-Za-z0-9_-]{43}$/.test(resumeToken))
        return error("invalid_resume_credentials", "La sesión de recuperación no es válida.", 400);
      const ip = cleanClientIp(input.clientIp);
      room.resumeAttempts = room.resumeAttempts || {};
      const attempts = room.resumeAttempts[ip] || { startedAt: now, count: 0 };
      if (now - attempts.startedAt >= 60 * 1000) { attempts.startedAt = now; attempts.count = 0; }
      if (attempts.count >= 30) return error("resume_rate_limited", "Demasiados intentos de recuperación. Espera un minuto.", 429);
      attempts.count++;
      room.resumeAttempts[ip] = attempts;
      for (const key of Object.keys(room.resumeAttempts)) {
        if (now - room.resumeAttempts[key].startedAt >= 5 * 60 * 1000) delete room.resumeAttempts[key];
      }
      const resumeIps = Object.keys(room.resumeAttempts);
      if (resumeIps.length > 256) {
        resumeIps.sort((a, b) => room.resumeAttempts[a].startedAt - room.resumeAttempts[b].startedAt);
        for (let i = 0; i < resumeIps.length - 256; i++) delete room.resumeAttempts[resumeIps[i]];
      }
      const participant = room.participants.find(p => p.id === playerId);
      await this.ctx.storage.put("room", room);
      if (!participant || !participant.resumeHash || !constantTimeEqual(participant.resumeHash, await sha256Hex(resumeToken)))
        return error("invalid_resume_credentials", "La sesión de recuperación no es válida.", 401);
      if (participant.connected)
        return error("session_still_connected", "La sesión ya tiene una conexión activa.", 409);
      if (!participant.disconnectedAt || !participant.resumeUntil || participant.resumeUntil < now)
        return error("resume_window_expired", "El tiempo para recuperar la llamada terminó.", 410);
      if (!participant.host && !participant.verified && participant.verifyExpiresAt <= now)
        return error("invitation_proof_expired", "La invitación pendiente caducó.", 410);

      // Replace stale, unused resume tickets for this participant before issuing a fresh one.
      for (const [hash, ticket] of Object.entries(room.pendingTickets || {})) {
        if (ticket && ticket.playerId === playerId) delete room.pendingTickets[hash];
      }
      const ticket = base64Url(randomBytes(32));
      room.pendingTickets[await sha256Hex(ticket)] = {
        playerId,
        expiresAt: Math.min(now + TICKET_TTL_MS, participant.resumeUntil),
        resume: true,
      };
      await this.ctx.storage.put("room", room);
      return json({ ok: true, ticket, expiresAt: room.expiresAt });
    });
  }

  async closeRoom(input) {
    const ownerHash = await sha256Hex(String(input.ownerKey || ""));
    const outcome = await this.ctx.blockConcurrencyWhile(async () => {
      const room = await this.ctx.storage.get("room");
      if (!room || room.closed) return { closed: true, changed: false };
      if (!constantTimeEqual(room.ownerHash, ownerHash)) return { denied: true };
      room.closed = true;
      room.closedAt = Date.now();
      room.history = [];
      room.pendingTickets = {};
      await this.ctx.storage.put("room", room);
      try { await this.ctx.storage.deleteAlarm(); } catch (_) {}
      return { closed: true, changed: true };
    });
    if (outcome.denied) return error("invalid_owner_key", "No tienes permiso para cerrar esta sala.", 403);
    if (outcome.changed) {
      this.broadcast({ type: "chat_cleared", reason: "room_closed", timestamp: Date.now() });
      this.broadcast({ type: "room_closed", reason: "host_closed" });
      for (const ws of this.ctx.getWebSockets()) {
        try { ws.close(4001, "Room closed"); } catch (_) {}
      }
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
    if (!participant || participant.connected) return error("participant_not_found", "El participante ya está conectado.", 409);
    const resumed = ticketData.resume === true;
    if (resumed && (!participant.disconnectedAt || !participant.resumeUntil || participant.resumeUntil < Date.now()))
      return error("resume_window_expired", "El tiempo para recuperar la llamada terminó.", 410);
    delete room.pendingTickets[ticketHash];
    participant.connected = true;
    participant.connectedAt = Date.now();
    participant.lastHeartbeatAt = participant.connectedAt;
    participant.disconnectedAt = null;
    participant.resumeUntil = null;
    const connectionId = randomHex(16);
    participant.sessionId = connectionId;
    await this.ctx.storage.put("room", room);
    await this.scheduleReconnectAlarm(room);

    const pair = new WebSocketPair();
    const client = pair[0];
    const server = pair[1];
    this.ctx.acceptWebSocket(server);
    server.serializeAttachment({ playerId: participant.id, connectionId });

    try {
      server.send(JSON.stringify({
        type: "welcome",
        roomId: room.id,
        resumed,
        self: publicParticipant(participant),
        participants: room.participants.filter(p => p.connected && (p.host || p.verified)).map(publicParticipant),
        history: participant.verified || participant.host ? room.history.slice(-50) : [],
        serverTime: Date.now(),
      }));
    } catch (_) {}
    if (resumed) {
      this.broadcast({ type: "participant_resumed", playerId: participant.id, nickname: participant.nickname, host: !!participant.host, timestamp: Date.now() }, server);
      await this.broadcastParticipants();
    }
    this.notifyInviteKeyRequests(room);

    // New clients remain invisible to the room until the host validates an
    // end-to-end proof of invitation-token possession.
    return new Response(null, { status: 101, webSocket: client });
  }

  notifyInviteKeyRequests(room) {
    if (!room || room.closed) return;
    const hosts = (room.participants || []).filter(p => p.host && p.connected && p.sessionId);
    const pending = (room.participants || []).filter(p => !p.host && !p.verified && p.connected && p.sessionId && p.keyExchangePublicKey);
    if (!hosts.length || !pending.length) return;
    for (const host of hosts) {
      for (const ws of this.ctx.getWebSockets()) {
        const attachment = ws.deserializeAttachment() || {};
        if (attachment.playerId !== host.id || attachment.connectionId !== host.sessionId) continue;
        for (const guest of pending) {
          this.send(ws, {
            type: "invite_key_request",
            playerId: guest.id,
            nickname: guest.nickname,
            publicKey: guest.keyExchangePublicKey,
          });
        }
      }
    }
  }

  async webSocketMessage(ws, message) {
    const attachment = ws.deserializeAttachment() || {};
    const playerId = attachment.playerId;
    const connectionId = attachment.connectionId;
    if (!playerId || !connectionId) return;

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
    if (data.type === "leave") {
      ws.serializeAttachment({ playerId, connectionId, leaving: true });
      await this.removeParticipantPermanently(ws);
      try { ws.close(1000, "Participant left"); } catch (_) {}
      return;
    }

    const now = Date.now();
    let rate = this.messageRates.get(ws);
    if (!rate || now - rate.startedAt >= WS_RATE_WINDOW_MS) {
      rate = { startedAt: now, total: 0, chat: 0, typing: 0 };
      this.messageRates.set(ws, rate);
    }
    rate.total++;
    if (data.type === "chat") rate.chat++;
    if (data.type === "typing") rate.typing++;
    if (rate.total > MAX_WS_MESSAGES_PER_WINDOW || rate.chat > MAX_CHAT_RATE || rate.typing > MAX_TYPING_RATE) {
      this.send(ws, { type: "error", code: "rate_limited" });
      try { ws.close(4008, "Rate limited"); } catch (_) {}
      return;
    }

    const room = await this.ctx.storage.get("room");
    if (!room || room.closed) return;
    const participant = room.participants.find(p => p.id === playerId && p.connected && p.sessionId === connectionId);
    if (!participant) {
      try { ws.close(4001, "Participant no longer active"); } catch (_) {}
      return;
    }
    if (!participant.host && !participant.verified && participant.verifyExpiresAt <= now) {
      const expiredRemoved = await this.ctx.blockConcurrencyWhile(async () => {
        const currentRoom = await this.ctx.storage.get("room");
        if (!currentRoom || currentRoom.closed) return false;
        const index = currentRoom.participants.findIndex(p => p.id === playerId && p.sessionId === connectionId && !p.host && !p.verified && p.verifyExpiresAt <= Date.now());
        if (index < 0) return false;
        currentRoom.participants.splice(index, 1);
        await this.ctx.storage.put("room", currentRoom);
        await this.scheduleReconnectAlarm(currentRoom);
        return true;
      });
      if (expiredRemoved) await this.broadcastParticipants();
      try { ws.close(4001, "Invitation proof expired"); } catch (_) {}
      return;
    }

    if (data.type === "kick") {
      if (!participant.host) {
        this.send(ws, { type: "error", code: "host_only" });
        return;
      }
      const targetPlayerId = String(data.playerId || "");
      if (!/^[a-f0-9]{16}$/.test(targetPlayerId) || targetPlayerId === playerId) {
        this.send(ws, { type: "error", code: "invalid_kick_target" });
        return;
      }
      const kicked = await this.kickParticipant(playerId, connectionId, targetPlayerId);
      if (!kicked) {
        this.send(ws, { type: "error", code: "kick_target_not_found" });
        return;
      }

      // Send a one-way removal notice to the exact active connection before
      // closing it. The member is already removed from durable room state, so
      // the old resume token cannot restore this session.
      let targetSocket = null;
      for (const candidate of this.ctx.getWebSockets()) {
        const targetAttachment = candidate.deserializeAttachment() || {};
        if (targetAttachment.playerId === kicked.participant.id &&
            targetAttachment.connectionId === kicked.connectionId) {
          targetSocket = candidate;
          break;
        }
      }
      if (targetSocket) {
        this.send(targetSocket, {
          type: "kicked",
          nickname: kicked.participant.nickname,
          message: "Te han expulsado de la sala.",
          timestamp: Date.now(),
        });
        targetSocket.serializeAttachment({
          playerId: kicked.participant.id,
          connectionId: kicked.connectionId,
          leaving: true,
        });
        try { targetSocket.close(4003, "Removed by room host"); } catch (_) {}
      }

      this.broadcast({
        type: "participant_left",
        playerId: kicked.participant.id,
        nickname: kicked.participant.nickname,
        reason: "kicked",
        timestamp: Date.now(),
      }, targetSocket || null);
      await this.broadcastParticipants();
      return;
    }

    if (data.type === "member_verified") {
      if (!participant.host) {
        this.send(ws, { type: "error", code: "host_only" });
        return;
      }
      const memberId = String(data.playerId || "");
      const verified = await this.verifyParticipant(playerId, connectionId, memberId);
      if (verified) {
        this.broadcast({ type: "participant_joined", participant: verified }, ws);
        await this.broadcastParticipants();
      }
      return;
    }

    if (!participant.host && !participant.verified && data.type !== "ping") {
      if (data.type !== "signal") {
        this.send(ws, { type: "error", code: "invitation_proof_required" });
        return;
      }
      const proofPayload = data.payload && typeof data.payload === "object" ? data.payload : null;
      const proofPayloadSize = proofPayload ? JSON.stringify(proofPayload).length : 999999;
      const host = room.participants.find(p => p.host && p.connected && p.verified);
      const proofText = proofPayload ? String(proofPayload.proof || "") : "";
      if (!host || proofPayloadSize > 256 || String(data.to || "") !== host.id || proofPayload.kind !== "call-proof" || !/^[A-Za-z0-9_-]{66}$/.test(proofText)) {
        this.send(ws, { type: "error", code: "invitation_proof_required" });
        return;
      }
      await this.routeSignal(playerId, connectionId, host.id, { kind: "call-proof", proof: proofText });
      return;
    }

    if (data.type === "ping") {
      // Re-read under the DO lock. The room object read near the start of this
      // handler may be stale if a concurrent alarm/resume updated the room.
      const heartbeatAccepted = await this.ctx.blockConcurrencyWhile(async () => {
        const currentRoom = await this.ctx.storage.get("room");
        if (!currentRoom || currentRoom.closed) return false;
        const currentParticipant = currentRoom.participants.find(p =>
          p.id === playerId && p.connected && p.sessionId === connectionId
        );
        if (!currentParticipant) return false;
        currentParticipant.lastHeartbeatAt = Date.now();
        await this.ctx.storage.put("room", currentRoom);
        await this.scheduleReconnectAlarm(currentRoom);
        return true;
      });
      if (!heartbeatAccepted) {
        try { ws.close(4001, "Participant session expired"); } catch (_) {}
        return;
      }
      this.send(ws, { type: "pong", time: Date.now(), echo: data.time || null });
      return;
    }

    if (data.type === "typing") {
      if (typeof data.active !== "boolean") {
        this.send(ws, { type: "error", code: "invalid_typing_status" });
        return;
      }
      // Typing presence is transient metadata only: it is never written to room history.
      this.broadcastTyping({
        type: "typing",
        playerId: participant.id,
        nickname: participant.nickname,
        active: data.active,
        timestamp: now,
      }, ws, room);
      return;
    }

    if (data.type === "chat") {
      const chatText = String(data.text || "");
      if (chatText.length < 111 || chatText.length > MAX_CHAT_LENGTH || !/^[A-Za-z0-9_-]+$/.test(chatText)) {
        this.send(ws, { type: "error", code: "encrypted_chat_required" });
        return;
      }
      const entry = await this.appendChat(playerId, connectionId, chatText);
      if (entry) this.broadcast(entry);
      else {
        try { ws.close(4001, "Participant session is no longer active"); } catch (_) {}
      }
      return;
    }

    if (data.type === "signal") {
      const targetId = String(data.to || "");
      const payloadText = JSON.stringify(data.payload ?? null);
      if (!targetId || payloadText.length > MAX_SIGNAL_BYTES) return;
      const payload = data.payload ?? null;
      const target = room.participants.find(p => p.id === targetId && p.connected && p.sessionId &&
        (p.host || p.verified || (participant.host && !p.verified && p.keyExchangePublicKey && payload && payload.kind === "invite-key-envelope")));
      if (!target) return;
      await this.routeSignal(playerId, connectionId, targetId, payload);
      return;
    }


    this.send(ws, { type: "error", code: "unknown_message_type" });
  }

  async webSocketClose(ws, code, reason) {
    this.messageRates.delete(ws);
    const attachment = ws.deserializeAttachment() || {};
    if (!attachment.leaving) await this.markParticipantDisconnected(ws);
    if (code >= 1000 && code < 5000 && ![1004, 1005, 1006, 1015].includes(code)) {
      try { ws.close(code, reason); } catch (_) {}
    }
  }

  async webSocketError(ws) {
    this.messageRates.delete(ws);
    const attachment = ws.deserializeAttachment() || {};
    if (!attachment.leaving) await this.markParticipantDisconnected(ws);
  }

  async kickParticipant(hostPlayerId, hostConnectionId, targetPlayerId) {
    return this.ctx.blockConcurrencyWhile(async () => {
      const room = await this.ctx.storage.get("room");
      if (!room || room.closed || room.expiresAt <= Date.now()) return null;
      const host = room.participants.find(p =>
        p.id === hostPlayerId && p.host && p.verified && p.connected && p.sessionId === hostConnectionId
      );
      const index = room.participants.findIndex(p =>
        p.id === targetPlayerId && !p.host && p.verified
      );
      if (!host || index < 0) return null;

      const target = room.participants[index];
      const connectionId = target.connected ? target.sessionId : null;
      room.participants.splice(index, 1);
      for (const [ticketHash, ticket] of Object.entries(room.pendingTickets || {})) {
        if (ticket && ticket.playerId === targetPlayerId) delete room.pendingTickets[ticketHash];
      }
      // Keep the same cleanup semantics as a normal verified-member departure.
      room.history = [];
      await this.ctx.storage.put("room", room);
      await this.scheduleReconnectAlarm(room);
      return { participant: target, connectionId };
    });
  }

  async verifyParticipant(hostPlayerId, hostConnectionId, memberId) {
    return this.ctx.blockConcurrencyWhile(async () => {
      const room = await this.ctx.storage.get("room");
      if (!room || room.closed) return null;
      const host = room.participants.find(p => p.id === hostPlayerId && p.host && p.connected && p.sessionId === hostConnectionId && p.verified);
      const target = room.participants.find(p => p.id === memberId && p.connected && !p.host && !p.verified);
      if (!host || !target || target.verifyExpiresAt <= Date.now()) return null;
      target.verified = true;
      target.verifiedAt = Date.now();
      target.verifyExpiresAt = 0;
      await this.ctx.storage.put("room", room);
      return publicParticipant(target);
    });
  }

  async appendChat(playerId, connectionId, chatText) {
    return this.ctx.blockConcurrencyWhile(async () => {
      const room = await this.ctx.storage.get("room");
      if (!room || room.closed) return null;
      const participant = room.participants.find(p => p.id === playerId && p.connected && p.sessionId === connectionId && (p.host || p.verified));
      if (!participant) return null;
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
      return entry;
    });
  }

  async markParticipantDisconnected(ws) {
    const attachment = ws.deserializeAttachment() || {};
    const playerId = attachment.playerId;
    const connectionId = attachment.connectionId;
    if (!playerId || !connectionId) return;
    const suspended = await this.ctx.blockConcurrencyWhile(async () => {
      const room = await this.ctx.storage.get("room");
      if (!room || room.closed) return null;
      const participant = room.participants.find(p => p.id === playerId);
      if (!participant || participant.sessionId !== connectionId || !participant.connected) return null;
      const now = Date.now();
      participant.connected = false;
      participant.disconnectedAt = now;
      participant.resumeUntil = now + RECONNECT_GRACE_MS;
      participant.sessionId = null;
      await this.ctx.storage.put("room", room);
      await this.scheduleReconnectAlarm(room);
      return participant;
    });
    if (!suspended) return;
    if (suspended.host || suspended.verified) {
      this.broadcast({
        type: "participant_suspended",
        playerId,
        nickname: suspended.nickname,
        host: !!suspended.host,
        resumeUntil: suspended.resumeUntil,
        timestamp: Date.now(),
      });
      await this.broadcastParticipants();
    }
  }

  async removeParticipantPermanently(ws) {
    const attachment = ws.deserializeAttachment() || {};
    const playerId = attachment.playerId;
    const connectionId = attachment.connectionId;
    if (!playerId) return;
    const outcome = await this.ctx.blockConcurrencyWhile(async () => {
      const room = await this.ctx.storage.get("room");
      if (!room) return null;
      const index = room.participants.findIndex(p => p.id === playerId && (!connectionId || p.sessionId === connectionId));
      if (index < 0) return null;
      const participant = room.participants[index];
      room.participants.splice(index, 1);
      if (participant.host || participant.verified) room.history = [];
      let hostClosed = false;
      if (participant.host && !room.closed) {
        room.closed = true;
        room.closedAt = Date.now();
        room.history = [];
        room.pendingTickets = {};
        hostClosed = true;
      }
      await this.ctx.storage.put("room", room);
      await this.scheduleReconnectAlarm(room);
      return { participant, hostClosed };
    });
    if (!outcome) return;
    const removed = outcome.participant;
    if (removed.host) {
      if (outcome.hostClosed) {
        this.broadcast({ type: "chat_cleared", reason: "host_left", timestamp: Date.now() });
        this.broadcast({ type: "room_closed", reason: "host_left" });
        for (const socket of this.ctx.getWebSockets()) { try { socket.close(4001, "Host left"); } catch (_) {} }
      }
      return;
    }
    if (removed.verified) {
      this.broadcast({ type: "chat_cleared", reason: "participant_left", playerId, nickname: removed.nickname, timestamp: Date.now() });
      this.broadcast({ type: "participant_left", playerId, nickname: removed.nickname, timestamp: Date.now() });
      await this.broadcastParticipants();
    }
  }

  async scheduleReconnectAlarm(room) {
    const now = Date.now();
    const deadlines = [];
    for (const participant of room.participants || []) {
      if (participant.connected) {
        const lastHeartbeat = participant.lastHeartbeatAt || participant.connectedAt || participant.joinedAt || now;
        deadlines.push(lastHeartbeat + HEARTBEAT_TIMEOUT_MS);
      } else if (participant.resumeUntil && participant.resumeUntil > now) {
        deadlines.push(participant.resumeUntil);
      } else if (!participant.host && !participant.verified && participant.verifyExpiresAt > now) {
        deadlines.push(participant.verifyExpiresAt);
      }
    }
    if (deadlines.length) await this.ctx.storage.setAlarm(Math.min.apply(null, deadlines));
    else {
      try { await this.ctx.storage.deleteAlarm(); } catch (_) {}
    }
  }

  async alarm() {
    const outcome = await this.ctx.blockConcurrencyWhile(async () => {
      const now = Date.now();
      const room = await this.ctx.storage.get("room");
      if (!room || room.closed) return { now, hostExpired: false, removed: [], suspended: [] };

      const suspended = [];
      for (const participant of room.participants) {
        if (!participant.connected) continue;
        const lastHeartbeat = participant.lastHeartbeatAt || participant.connectedAt || participant.joinedAt || now;
        if (now - lastHeartbeat < HEARTBEAT_TIMEOUT_MS) continue;
        suspended.push({
          id: participant.id,
          nickname: participant.nickname,
          host: !!participant.host,
          connectionId: participant.sessionId,
          resumeUntil: now + RECONNECT_GRACE_MS,
        });
        participant.connected = false;
        participant.disconnectedAt = now;
        participant.resumeUntil = now + RECONNECT_GRACE_MS;
        participant.sessionId = null;
      }

      // Unverified invitations expire independently; they must not occupy the
      // room's single pending-invitation slot forever.
      const removed = room.participants.filter(p =>
        (!p.connected && p.resumeUntil && p.resumeUntil <= now) ||
        (!p.host && !p.verified && p.verifyExpiresAt && p.verifyExpiresAt <= now)
      );
      const removedIds = new Set(removed.map(p => p.id));
      const hostExpired = removed.some(p => p.host);
      if (removed.length) {
        room.participants = room.participants.filter(p => !removedIds.has(p.id));
        if (hostExpired) {
          room.closed = true;
          room.closedAt = now;
          room.history = [];
        } else if (removed.some(p => p.verified)) {
          room.history = [];
        }
      }
      await this.ctx.storage.put("room", room);
      await this.scheduleReconnectAlarm(room);
      return { now, hostExpired, removed, suspended };
    });
    const now = outcome.now || Date.now();

    // Tell active clients immediately that a peer is temporarily unavailable.
    // Close the dead/half-open socket so its client can use the 45-second resume
    // path instead of remaining marked connected indefinitely.
    if (outcome.suspended.length) {
      for (const item of outcome.suspended) {
        this.broadcast({
          type: "participant_suspended",
          playerId: item.id,
          nickname: item.nickname,
          host: item.host,
          resumeUntil: item.resumeUntil,
          timestamp: now,
          reason: "heartbeat_timeout",
        });
      }
      const staleSessions = new Set(outcome.suspended
        .filter(item => item.connectionId)
        .map(item => item.id + ":" + item.connectionId));
      for (const ws of this.ctx.getWebSockets()) {
        const attachment = ws.deserializeAttachment() || {};
        if (staleSessions.has(String(attachment.playerId || "") + ":" + String(attachment.connectionId || ""))) {
          try { ws.close(4000, "Heartbeat timeout"); } catch (_) {}
        }
      }
      await this.broadcastParticipants();
    }

    if (outcome.hostExpired) {
      this.broadcast({ type: "chat_cleared", reason: "host_timeout", timestamp: now });
      this.broadcast({ type: "room_closed", reason: "host_timeout" });
      for (const ws of this.ctx.getWebSockets()) { try { ws.close(4001, "Host reconnect timeout"); } catch (_) {} }
      return;
    }
    for (const participant of outcome.removed) {
      if (participant.verified) {
        this.broadcast({ type: "chat_cleared", reason: "participant_timeout", playerId: participant.id, nickname: participant.nickname, timestamp: now });
        this.broadcast({ type: "participant_left", playerId: participant.id, nickname: participant.nickname, timestamp: now });
      }
    }
    if (outcome.removed.length) await this.broadcastParticipants();
  }

  async broadcastParticipants() {
    // Callers may already be running inside blockConcurrencyWhile (for example
    // the initial WebSocket resume path), so this read deliberately does not
    // enter a second DO critical section.
    const room = await this.ctx.storage.get("room");
    if (!room || room.closed) return;
    const participants = room.participants.filter(p => p.connected && (p.host || p.verified)).map(publicParticipant);
    this.broadcast({ type: "participants", count: participants.length, max: MAX_PARTICIPANTS, participants });
  }

  broadcastTyping(payload, except, room) {
    const encoded = JSON.stringify(payload);
    for (const socket of this.ctx.getWebSockets()) {
      if (socket === except) continue;
      const attachment = socket.deserializeAttachment() || {};
      const recipient = (room.participants || []).find(p =>
        p.id === attachment.playerId && p.connected && p.sessionId === attachment.connectionId && (p.host || p.verified)
      );
      if (!recipient) continue;
      try { socket.send(encoded); } catch (_) {}
    }
  }

  broadcast(payload, except) {
    const encoded = JSON.stringify(payload);
    for (const ws of this.ctx.getWebSockets()) {
      if (except && ws === except) continue;
      try { ws.send(encoded); } catch (_) {}
    }
  }

  async routeSignal(fromPlayerId, fromConnectionId, targetPlayerId, payload) {
    // Validate the sending socket and target session together. A socket that
    // was replaced by a resumed connection must not keep sending signals.
    return this.ctx.blockConcurrencyWhile(async () => {
      const room = await this.ctx.storage.get("room");
      if (!room || room.closed) return false;
      const sender = room.participants.find(p =>
        p.id === fromPlayerId && p.connected && p.sessionId === fromConnectionId
      );
      const target = room.participants.find(p =>
        p.id === targetPlayerId && p.connected && p.sessionId &&
        (p.host || p.verified || (sender && sender.host && !p.verified && p.keyExchangePublicKey && payload && payload.kind === "invite-key-envelope"))
      );
      if (!sender || !target) return false;
      if (!sender.host && !sender.verified && (payload == null || payload.kind !== "call-proof" || !target.host))
        return false;
      if (sender.host && !target.host && !target.verified && (payload == null || payload.kind !== "invite-key-envelope"))
        return false;

      const encoded = JSON.stringify({
        type: "signal",
        from: sender.id,
        fromName: sender.nickname,
        payload,
        timestamp: Date.now(),
      });
      for (const ws of this.ctx.getWebSockets()) {
        const attachment = ws.deserializeAttachment() || {};
        if (attachment.playerId === targetPlayerId && attachment.connectionId === target.sessionId) {
          try { ws.send(encoded); return true; } catch (_) { return false; }
        }
      }
      return false;
    });
  }

  send(ws, payload) {
    try { ws.send(JSON.stringify(payload)); } catch (_) {}
  }
}

async function createRoom(request, env, url) {
  const body = await readJson(request);
  const clientIp = cleanClientIp(request.headers.get("CF-Connecting-IP"));
  const limiter = env.ROOMS.get(env.ROOMS.idFromName("global-create-rate"));
  const rateResponse = await limiter.fetch("https://room.internal/internal/create-rate", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ clientIp }),
  });
  if (!rateResponse.ok) return rateResponse;
  const nickname = cleanNickname(body.nickname);
  const roomId = randomHex(16);
  const ownerKey = base64Url(randomBytes(32));
  const ownerHash = await sha256Hex(ownerKey);
  const playerId = randomHex(8);
  const ticket = base64Url(randomBytes(32));
  const resumeToken = base64Url(randomBytes(32));

  const stub = getRoomStub(env, roomId);
  const response = await stub.fetch("https://room.internal/internal/create", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ roomId, nickname, ownerHash, playerId, ticket, resumeToken }),
  });
  const result = await response.json();
  if (!response.ok || !result.ok) return json(result, response.status);

  const directory = env.ROOMS.get(env.ROOMS.idFromName("global-create-rate"));
  let inviteCode = "";
  for (let attempt = 0; attempt < 32; attempt++) {
    const candidate = randomInviteCode();
    const registration = await directory.fetch("https://room.internal/internal/register-invite-code", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ inviteCode: candidate, roomId, expiresAt: result.expiresAt }),
    });
    const registered = await registration.json();
    if (registration.ok && registered.ok && registered.registered) { inviteCode = candidate; break; }
  }
  if (!inviteCode) {
    try {
      await stub.fetch("https://room.internal/internal/close", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ ownerKey }),
      });
    } catch (_) {}
    return error("invite_code_allocation_failed", "No se pudo generar un código de invitación. Intenta crear la sala otra vez.", 503);
  }

  const wsUrl = makeWebSocketUrl(url, roomId, ticket);
  return json({
    ok: true,
    apiVersion: API_VERSION,
    roomId,
    inviteCode,
    ownerKey,
    playerId,
    ticket,
    resumeToken,
    wsUrl,
    maxParticipants: MAX_PARTICIPANTS,
    expiresAt: result.expiresAt,
  }, 201);
}

async function joinRoom(request, env, url) {
  const body = await readJson(request);
  const inviteCode = String(body.inviteCode || "");
  const keyExchangePublicKey = String(body.keyExchangePublicKey || "");
  if (!/^\d{12}$/.test(inviteCode))
    return error("invalid_invite_code", "El código de invitación debe tener 12 dígitos.", 400);
  if (!/^[A-Za-z0-9+/=]{100,1024}$/.test(keyExchangePublicKey))
    return error("invalid_key_exchange_key", "No se pudo iniciar el intercambio seguro de la clave.", 400);

  const directory = env.ROOMS.get(env.ROOMS.idFromName("global-create-rate"));
  const clientIp = cleanClientIp(request.headers.get("CF-Connecting-IP"));
  const lookupResponse = await directory.fetch("https://room.internal/internal/resolve-invite-code", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ inviteCode, clientIp }),
  });
  const lookup = await lookupResponse.json();
  if (!lookupResponse.ok || !lookup.ok) return json(lookup, lookupResponse.status);
  const roomId = String(lookup.roomId || "").toLowerCase();
  if (!/^[a-f0-9]{32}$/.test(roomId))
    return error("invite_not_found", "El código no existe o ya caducó.", 404);

  const nickname = cleanNickname(body.nickname);
  const playerId = randomHex(8);
  const ticket = base64Url(randomBytes(32));
  const resumeToken = base64Url(randomBytes(32));
  const stub = getRoomStub(env, roomId);

  const response = await stub.fetch("https://room.internal/internal/join", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ nickname, playerId, ticket, resumeToken, clientIp, keyExchangePublicKey }),
  });
  const result = await response.json();
  if (!response.ok || !result.ok) return json(result, response.status);

  return json({
    ok: true,
    apiVersion: API_VERSION,
    roomId,
    inviteCode,
    playerId: result.playerId,
    ticket: result.ticket,
    resumeToken,
    wsUrl: makeWebSocketUrl(url, roomId, result.ticket),
    maxParticipants: MAX_PARTICIPANTS,
    expiresAt: result.expiresAt,
  }, 200);
}

function getRoomStub(env, roomId) {
  if (!env.ROOMS) throw new Error("Falta la binding Durable Object ROOMS. Despliega con wrangler.jsonc.");
  const id = env.ROOMS.idFromName(roomId);
  return env.ROOMS.get(id);
}

async function readJson(request) {
  const declaredLength = Number(request.headers.get("Content-Length") || 0);
  if (Number.isFinite(declaredLength) && declaredLength > 32768)
    throw httpError(413, "body_too_large", "El cuerpo de la solicitud es demasiado grande.");

  if (!request.body) return {};
  const reader = request.body.getReader();
  const decoder = new TextDecoder("utf-8", { fatal: true });
  let text = "";
  let received = 0;
  try {
    while (true) {
      const part = await reader.read();
      if (part.done) break;
      received += part.value.byteLength;
      if (received > 32768) {
        try { await reader.cancel(); } catch (_) {}
        throw httpError(413, "body_too_large", "El cuerpo de la solicitud es demasiado grande.");
      }
      text += decoder.decode(part.value, { stream: true });
    }
    text += decoder.decode();
  } catch (err) {
    if (err && err.statusCode) throw err;
    throw httpError(400, "invalid_json", "El cuerpo JSON no es válido.");
  } finally {
    try { reader.releaseLock(); } catch (_) {}
  }
  try { return text ? JSON.parse(text) : {}; }
  catch (_) { throw httpError(400, "invalid_json", "El cuerpo JSON no es válido."); }
}

function httpError(statusCode, code, message) {
  const err = new Error(message);
  err.statusCode = statusCode;
  err.code = code;
  return err;
}

function pruneCreateRates(rates, now) {
  const keys = Object.keys(rates);
  for (const key of keys) {
    const item = rates[key];
    if (!item || now - item.startedAt >= CREATE_RATE_WINDOW_MS) delete rates[key];
  }
  const remaining = Object.keys(rates);
  if (remaining.length > 2048) {
    remaining.sort((a, b) => rates[a].startedAt - rates[b].startedAt);
    for (let i = 0; i < remaining.length - 2048; i++) delete rates[remaining[i]];
  }
  return rates;
}

function cleanupPending(room, now) {
  for (const [hash, ticket] of Object.entries(room.pendingTickets || {})) {
    if (!ticket || ticket.expiresAt <= now) {
      delete room.pendingTickets[hash];
      if (ticket && ticket.playerId) {
        const pending = room.participants.find(p => p.id === ticket.playerId);
        if (pending && !pending.host && !pending.verified && !pending.connected &&
            pending.verifyExpiresAt && pending.verifyExpiresAt <= now) {
          room.participants = room.participants.filter(p => p.id !== pending.id);
        }
      }
    }
  }
  // Verification expiry is independent from ticket expiry. Hosts and verified
  // members are never removed by stale join-ticket cleanup.
  room.participants = room.participants.filter(p => p.host || p.verified || !p.verifyExpiresAt || p.verifyExpiresAt > now);
}

function publicParticipant(p) {
  return {
    id: p.id,
    nickname: p.nickname,
    host: !!p.host,
    verified: !!p.verified,
    muted: !!p.muted,
    activity: p.activity || "",
    connected: !!p.connected,
  };
}

function cleanClientIp(value) {
  const ip = String(value || "unknown").trim().slice(0, 64);
  return /^[0-9a-fA-F:.]{2,64}$/.test(ip) ? ip.toLowerCase() : "unknown";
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

function randomInviteCode() {
  let code = "";
  while (code.length < 12) {
    const bytes = randomBytes(32);
    for (let i = 0; i < bytes.length && code.length < 12; i++) {
      // Rejection sampling avoids modulo bias in the decimal digits.
      if (bytes[i] < 250) code += String(bytes[i] % 10);
    }
  }
  return code;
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
