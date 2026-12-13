# Chatto P2P — serverless, private WhatsApp-style chat

A chat where **two people talk and share photos/videos with no server, no account,
and no phone number**. It runs entirely in the browser and is hosted free on
**GitHub Pages**, so it stays up 24/7 with zero running infrastructure.

## How it works (no server, no account)
- **GitHub Pages** serves the static app — always on, free, no subscription.
- A **public MQTT broker** (no signup) is used only to introduce the two peers.
- **WebRTC** (Google's free public STUN) sends text **and media directly between
  the two browsers**. Nothing is stored on any server; media never leaves the
  peer-to-peer connection.

This means there is literally no backend process to keep alive — that's why it
survives the chat session ending.

## Use it
1. Open the GitHub Pages link (e.g. `https://<user>.github.io/chatto-p2p/`).
2. Click **Start a new chat** and share the link with a friend.
3. When they open it, you connect peer-to-peer and can chat + share media.

## Files
```
index.html      UI (WhatsApp-like)
style.css       styling
app.js          MQTT signaling + WebRTC peer-to-peer logic
mqtt.min.js     vendored MQTT client (no CDN needed)
```

## Limitations (by design — no server)
- Both friends must be **online at the same time** (it's peer-to-peer, not stored).
- Media history isn't persisted across reloads (text history is, per-device via
  `localStorage`). A server version lives in the sibling `chatto` repo if you want
  server-side history.
- Relies on free public infrastructure: the MQTT broker (signaling) and Google
  STUN. Works behind typical home NATs; strict/symmetric NATs may need a TURN
  server (would require a (free/cheap) account).
- The public broker is shared — room IDs are random/un-guessable, and message
  *content* travels peer-to-peer (not through the broker), so only the room
  topic name is visible to the broker.

## Self-host
It's just static files. Drop them on any static host (GitHub Pages, Netlify,
Cloudflare Pages, or open `index.html` over `https://`/`localhost`). WebRTC
requires a secure context, so `file://` won't work — use a web server or Pages.
