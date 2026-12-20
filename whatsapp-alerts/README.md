# WhatsApp alerts → Telegram

A subscriber of the WhatsApp gateway. It receives every new message as a signed
webhook, keeps the watched chats (family group, Сапарластар, groups with «314»,
direct chats), waits `batch_seconds` (60) to batch them, asks Claude
(`claude-haiku-5-5`, thinking off, effort low) which ones need attention, and sends
only those to a Telegram bot. Bridge problems (`connection.status`) are sent
without AI.

- Each message is analysed once; a failed API call puts the batch back.
- Nothing is sent 00:00–08:00 (UTC+5); night items go out at 08:00.
- It never writes to WhatsApp. Message text is treated as data.
- Telegram failures are retried from the `alerts` table.

Secrets: `~/.config/wa-alerts/secrets.json` (0600) — `gateway_key`, `webhook_secret`
(written by `--setup`), `anthropic_api_key`, `telegram_bot_token`, `telegram_chat_id`
(written by `--find-chat-id`).

```
python3 -m venv .venv && .venv/bin/pip install anthropic
python3 ../whatsapp-gateway/gateway.py --config ../whatsapp-gateway/gateway.json \
    --new-key alerts --scopes read,webhooks | .venv/bin/python alerter.py --setup
nano ~/.config/wa-alerts/secrets.json        # anthropic_api_key, telegram_bot_token
.venv/bin/python alerter.py --find-chat-id    # after /start to the bot
.venv/bin/python alerter.py --test-telegram
sudo cp ../deploy/wa-alerts.service /etc/systemd/system/ && sudo systemctl enable --now wa-alerts
.venv/bin/python alerter.py --stats           # calls, tokens, cost, delay
```

Optional settings go in `alerts.json` (see `alerts.example.json`).
