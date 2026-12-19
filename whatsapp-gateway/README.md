# WhatsApp gateway

An independent service on top of the WhatsApp bridge. CRMs (amoCRM, EduCRM),
Supabase or an AI alerter connect to the gateway, never to the bridge itself,
so any number of systems can be added without touching WhatsApp.

```
WhatsApp -> bridge (Go) -> messages.db --read only--> gateway --webhooks--> amoCRM, EduCRM, Supabase...
                 ^                                       |
                 +------- /api/send (localhost) <--------+ REST API (X-Api-Key)
```

## Webhooks

Events use the same envelope as Radist.Online, so a receiver written for
Radist (for example the Supabase `ingest` function) understands them:

```json
{
  "company_id": "314online",
  "event_type": "messages.create",
  "event_id": "stable id, use it to deduplicate",
  "sent_at": "2026-12-19T19:25:16.876Z",
  "event": {
    "connection_id": "wa-main",
    "contact_id": "77758581409",
    "chat_id": "199437527846963@lid",
    "chat": {"id": "...", "name": "Nurali NEW", "is_group": false, "phone": "77758581409"},
    "message": {
      "message_id": "...", "direction": "inbound", "message_type": "text|image|video|audio|file",
      "author": {"id": "...", "name": "Nurali NEW", "phone": "77758581409"},
      "created_at": "...", "received_at": "...",
      "text": {"text": "..."}
      // or "image" / "audio" / "file": {"caption", "filename", "mime_type", "url"}
    }
  }
}
```

Other events: `connection.status` (state, previous_state, problem) when the
WhatsApp session connects, drops, is logged out or banned, or the bridge stops;
`webhook.test` from `POST /v1/webhooks/{id}/test`.

Delivery: persistent queue in `gateway.db`. 2xx = delivered; 4xx other than
408/429 = rejected, not retried; anything else or no answer within 5 s =
retried every 60 s, up to 60 times (as Radist does). At-least-once: receivers
should deduplicate on `event_id`. Order is not guaranteed across retries; sort
by `message.created_at`.

Every request is signed: `X-Signature: sha256=HMAC_SHA256(secret, X-Timestamp + "." + body)`.
The secret is returned once when the webhook is created.

Media links (`url`) are signed and expire after 7 days; they need no API key.

## REST API

Header `X-Api-Key`. Keys are scoped: `read`, `webhooks`, `send`, `admin`.

| Method | Path | Scope |
|---|---|---|
| GET | /v1/health | read |
| GET | /v1/connections | read |
| GET | /v1/chats?query=&limit=&offset= | read |
| GET | /v1/chats/{chat_id}/messages?limit=&before= | read |
| GET | /v1/contacts?query= | read |
| POST | /v1/messages `{"chat_id" or "phone", "text"}` | send (and `allow_send: true`) |
| GET, POST | /v1/webhooks `{"name", "url", "events", "filter"}` | webhooks |
| GET, PATCH, DELETE | /v1/webhooks/{id} | webhooks |
| POST | /v1/webhooks/{id}/test, /replay | webhooks |
| GET | /v1/webhooks/{id}/deliveries | webhooks |

Webhook filter: `{"chat_ids": [...]}` (only these), `{"exclude_chat_ids": [...]}`,
`{"groups": false}` or `{"direct": false}`.

Sending is off by default. This number is connected through WhatsApp Web
(QR), which WhatsApp can ban for automated or bulk sending; keep it off unless
needed, and keep `send_per_minute` low. Only WABA (the official API) removes
that risk.

## Install on the VPS

```bash
cd ~/whatsapp-mcp-app
cp whatsapp-gateway/gateway.example.json whatsapp-gateway/gateway.json
nano whatsapp-gateway/gateway.json                      # public_base_url, account_id
python3 -I whatsapp-gateway/gateway.py --config whatsapp-gateway/gateway.json --new-key educrm --scopes read,webhooks
sudo cp deploy/wa-gateway.service /etc/systemd/system/
sudo systemctl daemon-reload && sudo systemctl enable --now wa-gateway.service
curl -s localhost:8090/v1/health -H "X-Api-Key: <key>"
```

For other servers to reach it, put HTTPS in front (see `deploy/Caddyfile.example`)
and open port 443. The gateway itself listens only on 127.0.0.1.
