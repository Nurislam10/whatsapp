# WhatsApp server monitor

Sends a Telegram message as soon as something on the WhatsApp server breaks,
the way Radist.Online does, and a "fixed" message when it is back. No AI, no
paid API, standard library only.

What it watches every minute:

| Check | Example message |
|---|---|
| Services wa-bridge, wa-gateway, wa-sessions, wa-mcp, caddy: stopped, failed or crash-looping | "wa-gateway істемей тұр" + last log lines |
| Gateway answers on 127.0.0.1 and the public address answers through Caddy | "Сайт сырттан ашылмайды" |
| Main number: logged out, banned, disconnected, bridge heartbeat stale | "Негізгі нөмір WhatsApp-тан шығарылды" |
| Extra numbers that were linked once: logged out / need a QR, banned, disconnected | "«Тест нөмір» WhatsApp-тан ажырады" + secret QR link to rescan |
| Free disk space under 10% | "Серверде орын аз қалды" |

Rules: a problem is reported after 2 minutes (5 for a disconnect, which often
fixes itself), reminded every 3 hours, and "түзелді" is sent when it is gone.
From 00:00 to 08:00 (UTC+5) only critical problems are sent (wa-bridge,
wa-gateway, caddy, the site, the main number, disk); the rest come in one
morning summary. A number that was never linked (just added, QR not scanned
yet) causes no alert.

The VPS cannot report its own total death (power, network). For that add an
outside check of `https://<gateway>/healthz` (it answers `{"ok": true}`
without a key), for example UptimeRobot with Telegram notifications.

## Install

1. In Telegram open @BotFather, send `/newbot`, choose a name and a username
   ending in `bot`. BotFather answers with a token. Open the new bot, press
   Start and write any message to it.
2. On the VPS:

```bash
cd ~/whatsapp-mcp-app
cp whatsapp-monitor/monitor.example.json whatsapp-monitor/monitor.json
python3 -I whatsapp-monitor/monitor.py --config whatsapp-monitor/monitor.json --setup   # paste the token (hidden)
python3 -I whatsapp-monitor/monitor.py --config whatsapp-monitor/monitor.json --once    # what it sees now
sudo cp deploy/wa-monitor.service /etc/systemd/system/
sudo systemctl daemon-reload && sudo systemctl enable --now wa-monitor
```

The token and chat id stay in `~/.config/wa-monitor/secrets.json` (mode 600).

After every deploy run `sh deploy/check.sh`: services, local and public
health, branch, and the monitor's own view.
