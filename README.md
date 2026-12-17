# VOICE Network Worker

Worker backend para VOICE. El nombre del Worker está fijado como `voice-network`, para desplegar sobre el Worker que ya existe en:

`https://voice-network.networkrelayserver.workers.dev`

## Qué incluye esta primera fase

- Crear salas con un token de invitación aleatorio de 256 bits.
- Unirse mediante token, sin escribir IP ni puerto.
- Máximo de cuatro participantes por sala.
- Durable Object SQLite por sala para estado consistente.
- WebSocket persistente para presencia, chat y señalización P2P.
- Estado de micrófono y actividad por participante.
- Invitaciones de archivo (solo negociación/avisos; el contenido binario todavía no pasa por este Worker).
- Endpoint para credenciales TURN de corta duración, si se configura una TURN key.
- Clave administrativa separada del token de invitación.
- Ticket WebSocket de un solo uso y 60 segundos de vigencia.
- Token de sala válido hasta 12 horas o hasta cerrar la sala.

## Lo que NO hace este Worker

- No retransmite paquetes Opus por sí mismo: un Worker HTTP no es un servidor UDP.
- No realiza NAT hole punching por sí solo. VOICE debe intercambiar candidatos con los mensajes `signal` y ejecutar ICE/STUN/TURN en C#.
- No retransmite todavía los bytes de archivos. Las ofertas y respuestas de archivos sí se pueden señalizar por WebSocket; la transferencia actual debe ser directa. R2 será la siguiente fase para redes donde TCP directo falle.
- No almacena ni registra el token de invitación en logs. La sala guarda únicamente su hash SHA-256.
- No cifra extremo a extremo el chat. El tramo entre VOICE y Cloudflare va por HTTPS/WSS.

## Despliegue recomendado (sin instalar herramientas en Windows)

El Worker existente fue creado desde el Dashboard. La forma más sencilla de desplegar el proyecto con Durable Objects desde tu PC Windows es usar **Workers Builds** con GitHub; el build se ejecuta en la infraestructura de Cloudflare.

1. Extrae este ZIP.
2. Crea un repositorio nuevo en GitHub, por ejemplo `voice-network-worker`.
3. Sube el CONTENIDO de esta carpeta a la raíz del repositorio. Deben quedar `wrangler.jsonc`, `package.json` y `src/index.js` en la raíz/ruta indicada.
4. Abre Cloudflare Dashboard → **Workers & Pages** → selecciona el Worker existente **voice-network**.
5. Entra en **Settings → Builds → Connect** y conecta el repositorio de GitHub.
6. Selecciona la rama `main`.
7. En los ajustes de build deja:
   - Root directory: `/` (raíz del repositorio).
   - Build command: `npm install`.
   - Deploy command: `npx wrangler deploy`.
8. Guarda y lanza el primer build.

**Importante:** `name` dentro de `wrangler.jsonc` es exactamente `voice-network`; debe coincidir con el Worker existente. El bloque `exports` registra el Durable Object con almacenamiento SQLite. No añadas otro namespace manualmente ni cambies el nombre de la clase.

Cloudflare Workers Builds puede conectar un Worker existente a GitHub y desplegar cuando se hace push. El uso de `exports` es el método declarativo recomendado para registrar una clase Durable Object nueva con SQLite.

## Comprobar despliegue

Abre:

`https://voice-network.networkrelayserver.workers.dev/health`

Debe devolver JSON con:

- `ok: true`
- `service: "VOICE Network"`
- `role: "signaling-and-room-coordination"`
- `audioRelay: false`

Si todavía aparece `Hello World!`, el build no ha reemplazado el Worker.

También puedes abrir `/api/info` para ver el contrato de API.

## API HTTP

Base URL:

`https://voice-network.networkrelayserver.workers.dev`

### Crear sala

`POST /api/rooms/create`

```json
{
  "nickname": "Santi"
}
```

Respuesta `201`:

```json
{
  "ok": true,
  "roomId": "32 caracteres hexadecimales",
  "token": "VC1-<roomId>-<secreto aleatorio>",
  "ownerKey": "secreto administrativo privado",
  "playerId": "identificador del anfitrión",
  "ticket": "ticket WebSocket de un solo uso",
  "wsUrl": "wss://.../api/rooms/<roomId>/ws?ticket=...",
  "maxParticipants": 4,
  "expiresAt": 0
}
```

Comparte únicamente `token`. No compartas `ownerKey` ni `ticket`.

### Unirse con token

`POST /api/rooms/join`

```json
{
  "nickname": "Ethan",
  "token": "VC1-..."
}
```

Respuesta `200`: `roomId`, `playerId`, `ticket`, `wsUrl`, `maxParticipants` y `expiresAt`.

El token es un secreto de invitación. El servidor guarda su SHA-256, no el token original.

### Cerrar sala

`POST /api/rooms/{roomId}/close`

```json
{
  "ownerKey": "la clave ownerKey devuelta al crear la sala"
}
```

### Credenciales TURN (opcional)

`POST /api/rooms/{roomId}/turn-credentials`

```json
{
  "token": "VC1-...",
  "ttl": 3600
}
```

Si TURN no está configurado responde `503 turn_not_configured`.

## Configurar Cloudflare TURN

1. Cloudflare Dashboard → **Realtime → TURN Server**.
2. Crea una TURN key.
3. Guarda su `uid` y `secret` (el secret solo se muestra al crearla).
4. En el Worker `voice-network`, abre **Settings → Variables and Secrets**.
5. Crea dos Secrets:
   - `TURN_KEY_ID` = `uid` de la TURN key.
   - `TURN_KEY_API_TOKEN` = `secret` de la TURN key.
6. Redeploy.

El secreto de TURN permanece en Cloudflare. VOICE solo recibe credenciales temporales `iceServers`.

## WebSocket y mensajes

Conecta con la URL `wsUrl` devuelta por create/join. El ticket es de un solo uso y expira en 60 segundos.

Mensajes cliente → servidor:

```json
{"type":"ping","time":123}
{"type":"chat","text":"Hola"}
{"type":"signal","to":"PLAYER_ID","payload":{"candidate":"..."}}
{"type":"mic","muted":true}
{"type":"activity","title":"Halo"}
{"type":"file_offer","to":"PLAYER_ID","transferId":"t1","name":"archivo.zip","size":12345}
{"type":"file_response","to":"PLAYER_ID","transferId":"t1","accepted":true}
{"type":"file_cancel","to":"PLAYER_ID","transferId":"t1","reason":"cancelled"}
```

Mensajes servidor → cliente:

- `welcome`: identidad, participantes conectados e historial reciente.
- `participants`: lista actual y contador `count/max`.
- `participant_joined` / `participant_left`.
- `chat`: mensaje con nombre, ID y timestamp.
- `signal`: payload P2P dirigido a un participante.
- `mic_state` y `activity`.
- `file_offer`, `file_response`, `file_cancel`.
- `pong`, `room_closed`, `error`.

El Worker guarda los últimos 100 mensajes de chat por sala. Los clientes deben aplicar límites de tamaño y validar los tipos de mensaje.

## Estado de compatibilidad

Este paquete es el backend de señalización. Para que el EXE funcione sin Radmin falta integrar en el cliente C#:

1. Llamadas HTTPS create/join.
2. Cliente WebSocket TLS para .NET Framework 4.
3. Intercambio STUN/ICE usando `signal`.
4. Cliente TURN nativo para la ruta de respaldo.
5. Actualizar la señalización de ofertas/respuestas de transferencia de archivos.

No afirmes que el micrófono ya funciona sin Radmin hasta probar la ruta UDP directa y la ruta TURN en dos redes externas distintas.
