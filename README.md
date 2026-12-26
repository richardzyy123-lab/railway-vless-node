# railway-vless-node

Minimal VLESS-over-WebSocket node for Railway. Zero npm dependencies,
pure Node.js standard library (Node >= 18).

## Routes

- `GET /` → `ok`
- `GET /sub?token=<SUB_TOKEN>` → base64-encoded subscription with two
  VLESS nodes （美国加利福尼亚机房 / 新加坡机房）. Without a correct token
  this returns 404 (fail-closed).
- `WS /ws` → VLESS, TCP command only. UDP is rejected.

## Environment variables (set in Railway, never commit real values)

| Variable    | Required | Meaning                                                        |
| ----------- | -------- | -------------------------------------------------------------- |
| `UUID`      | yes      | VLESS user UUID. Server refuses to start without a valid one.  |
| `SUB_TOKEN` | yes*     | Token required to fetch `/sub`. *Without it `/sub` is off.     |
| `SUB_HOSTS` | no       | Comma-separated public hosts used in subscription links, e.g. `us-xxx.up.railway.app,sg-xxx.up.railway.app`. If unset, `/sub` derives a single host from the `Host` header (local testing). |
| `PORT`      | no       | Listen port. Defaults to 8080; Railway injects its own.        |

## Railway deployment notes

1. Create one service per region from this GitHub repo
   (US West / California and Southeast Asia / Singapore).
2. Generate a public domain for each service with target port **8080**
   (or the value Railway assigns via `PORT` — the app respects `PORT`).
3. Set the same `UUID`, `SUB_TOKEN`, and `SUB_HOSTS` (both domains,
   comma-separated, US first, Singapore second) on **both** services,
   so `/sub` from either domain returns both nodes.
4. Subscription URL: `https://<either-domain>/sub?token=<SUB_TOKEN>`.
5. Clients connect to port 443 with TLS + WebSocket, path `/ws`
   (Railway terminates TLS at its edge).

## Local run

```sh
UUID=<your-uuid> SUB_TOKEN=<your-token> SUB_HOSTS=us.example.com,sg.example.com npm start
curl localhost:8080/            # ok
curl "localhost:8080/sub?token=<your-token>" | base64 -d
```

## Tests

```sh
node test/run-tests.js
```

Spawns the server with throwaway credentials and verifies `/`, `/sub`
token gating + decoding, a real VLESS-over-WebSocket relay to a local
HTTP target, and rejection of a wrong UUID.
