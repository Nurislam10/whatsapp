# WhatsApp watcher

An AI-free process on the VPS that turns new WhatsApp messages into one Claude
analysis run, about a minute after they arrive.

```
WhatsApp ──> whatsapp-bridge (Go) ──> store/messages.db ──> watcher.py ──POST /fire──> Claude scheduled task
                    │                        ▲                    │                    (posts alerts to Nurislam)
                    └── bridge_status ───────┘                    └── state.json, fires.log
```

## What it does

- Polls `messages.db` every 5 s for rows with a new `received_at` (set by the
  bridge when it first saves a message).
- Keeps only watched chats: the family group, Сапарластар, groups whose name
  contains `314` and had a message in the last 30 days, and all direct chats
  (`--list-chats` shows the routing).
- Waits `batch_seconds` (60) after the first new message, then sends all
  pending messages of all watched chats in ONE fire, with a few earlier
  messages per chat as context.
- Never sends a message twice: keys of fired messages are kept in
  `state.json`, and the cursor only moves forward.
- Skips batches made only of your own messages or short replies such as "ок".
- Quiet hours 00:00–08:00 (UTC+5): nothing is fired; night messages go out in
  one batch at 08:00.
- Rate limits: at most `max_fires_per_hour` (24, below the API limit of 30 per
  task per hour) and at least `min_seconds_between_fires` (150 s) apart.
  Messages that arrive in between join the next batch.
- Health: reads `bridge_status` once a minute and reports, once per problem,
  a stale heartbeat, a session that is logged out, replaced, banned, or
  disconnected for over 5 minutes, undecryptable messages and failed saves.
  Recovery is reported once too.

The payload format (`WA-BATCH v1`) groups messages per chat with category,
chat JID, local time, resolved sender name and phone, and media markers. It is
modelled on the message-event shape common to messaging APIs (for example
Radist.Online's `messages.create`: chat, author, direction, type, created_at),
so the same events can later feed amoCRM or EduCRM.

## Install on the VPS

```bash
cd ~/whatsapp-mcp-app && git pull
cd whatsapp-bridge && go build -o whatsapp-bridge . && cd ..
sudo mkdir -p /etc/systemd/system/wa-bridge.service.d
sudo cp deploy/wa-bridge-restart.conf /etc/systemd/system/wa-bridge.service.d/restart.conf
sudo systemctl daemon-reload && sudo systemctl restart wa-bridge.service

cp whatsapp-watcher/config.example.json whatsapp-watcher/config.json
nano whatsapp-watcher/config.json        # put the Fire URL in fire_url
mkdir -p ~/.config/wa-watcher && chmod 700 ~/.config/wa-watcher
nano ~/.config/wa-watcher/token          # paste the API token, save
chmod 600 ~/.config/wa-watcher/token

python3 -I whatsapp-watcher/watcher.py --list-chats
sudo cp deploy/wa-watcher.service /etc/systemd/system/
sudo systemctl daemon-reload && sudo systemctl enable --now wa-watcher.service
journalctl -u wa-watcher.service -f
```

Without `fire_url` the watcher runs dry: it prints the payload instead of
firing, which is a safe first test.

## Measure

```bash
python3 -I whatsapp-watcher/watcher.py --stats
curl -s localhost:8080/api/health
```
