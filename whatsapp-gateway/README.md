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

## Several numbers

`wa-main` is the main number: the old single bridge, untouched. Extra numbers
run in the sessions manager, the same Go program started with
`--sessions DIR --port 8081` (service `wa-sessions`). Each extra number has its
own folder `DIR/<id>/` (login in `whatsapp.db`, messages in `messages.db`), so
numbers never mix. The gateway reads `DIR/sessions.json` to know them.

Adding a number (like Radist's "Добавить номер"):

1. Open `https://<gateway>/panel`, enter a key with the `admin` scope
   (kept only in that browser tab), type a name, press "+ Нөмір қосу".
2. Scan the QR code on the page with the phone: WhatsApp → Настройки →
   Связанные устройства → Привязка устройства. The code renews by itself.
3. Or press "QR сілтемесін көшіру" and send the link to the number's owner:
   `/connect/<id>?t=<secret>` shows only that number's QR and status, without
   the panel. Anyone with the link can link a phone to that slot, so share it
   only with the owner.

States: `needs_qr`, `qr_timeout` (nobody scanned; press "Жаңа QR"),
`passkey_confirm` (press "Кіруді растау"), `paired`, `connected`,
`disconnected` (reconnects by itself), `logged_out` (removed on the phone; new
QR), `temporary_ban`, `stream_replaced`, `connect_failure`, `bridge_down`.
`connection.status` webhooks and `/v1/connections` also give Radist-style
`status_type` (good/bad) and `status_subtype` (`normal`,
`whatsapp_qr_not_scanned`, `generic_authorization_error`,
`generic_connection_error`).

Removing a number logs the linked device out of WhatsApp and renames its
folder to `<id>.deleted-<time>`, so its chats can still be restored by hand.

Private numbers: numbers in `private_connections` (by default `wa-main`, the
owner's personal number) reach a webhook only if the webhook lists them in
`filter.connection_ids`. A webhook without `connection_ids` gets every other
number. So a CRM webhook never receives personal chats by accident.

## REST API

Header `X-Api-Key`. Keys are scoped: `read`, `webhooks`, `send`, `admin`.

| Method | Path | Scope |
|---|---|---|
| GET | /v1/health | read |
| GET | /v1/connections (admin keys also get `connect_url`) | read |
| POST | /v1/connections `{"name"}`: add a number, starts QR pairing | admin |
| GET | /v1/connections/{id} | read |
| GET | /v1/connections/{id}/qr.png | admin |
| POST | /v1/connections/{id}/qr: new QR, or reconnect a logged-in number | admin |
| POST | /v1/connections/{id}/passkey-confirm | admin |
| DELETE | /v1/connections/{id} `{"confirm": true}` | admin |
| GET | /v1/chats?connection_id=&query=&limit=&offset= | read |
| GET | /v1/chats/{chat_id}/messages?connection_id=&limit=&before= | read |
| GET | /v1/contacts?connection_id=&query= | read |
| POST | /v1/messages `{"connection_id", "chat_id" or "phone", "text"}` | send (and `allow_send: true`) |
| GET, POST | /v1/webhooks `{"name", "url", "events", "filter"}` | webhooks |
| GET, PATCH, DELETE | /v1/webhooks/{id} | webhooks |
| POST | /v1/webhooks/{id}/test, /replay | webhooks |
| GET | /v1/webhooks/{id}/deliveries | webhooks |

`connection_id` defaults to `wa-main`.

Webhook filter: `{"connection_ids": [...]}` (only these numbers),
`{"chat_ids": [...]}` (only these chats), `{"exclude_chat_ids": [...]}`,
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
