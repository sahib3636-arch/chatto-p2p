/* global mqtt */
(function () {
  'use strict';

  // ---------- helpers ----------
  const $ = (id) => document.getElementById(id);
  const rid = () => Math.random().toString(36).slice(2, 10);
  const fmtTime = (ts) => new Date(ts || Date.now()).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
  function hashCode(s) { let h = 0; for (let i = 0; i < s.length; i++) h = (h * 31 + s.charCodeAt(i)) | 0; return Math.abs(h); }

  const MYID = rid();
  const BROKERS = ['wss://broker.emqx.io:8084/mqtt', 'wss://broker.hivemq.com:8884/mqtt'];
  let brokerIdx = 0;

  let ROOM = null, mqttClient = null, pc = null, dc = null;
  let makingOffer = false, ignoreOffer = false, peerConnected = false, peerPresent = false;
  let isInitiator = false, polite = false, roleChosen = false, remoteId = null;
  let pendingCandidates = [];
  let setupDataChannel = null;

  const SIG = () => `chatto/${ROOM}/sig`;
  const CHAT = () => `chatto/${ROOM}/chat`;
  const renderedEls = {};
  const incoming = {}; let curFileId = null;
  const fileQ = []; let sendingFile = false;

  // ---------- DOM ----------
  const startScreen = $('startScreen'), chatScreen = $('chatScreen');
  const messagesEl = $('messages'), textInput = $('textInput');
  const peerStatus = $('peerStatus'), typingIndicator = $('typingIndicator');
  const shareToast = $('shareToast'), shareLink = $('shareLink'), codeInput = $('codeInput');

  // ---------- IndexedDB (undeletable, per-device history) ----------
  function openDB() {
    return new Promise((res, rej) => {
      const r = indexedDB.open('chatto', 1);
      r.onupgradeneeded = () => { const db = r.result; if (!db.objectStoreNames.contains('messages')) { const s = db.createObjectStore('messages', { keyPath: 'id' }); s.createIndex('room', 'room', { unique: false }); } };
      r.onsuccess = () => res(r.result); r.onerror = () => rej(r.error);
    });
  }
  async function dbSave(m) { const db = await openDB(); return new Promise((res) => { const tx = db.transaction('messages', 'readwrite'); tx.objectStore('messages').put(m); tx.oncomplete = () => res(); }); }
  async function dbGet(id) { const db = await openDB(); return new Promise((res) => { const tx = db.transaction('messages', 'readonly'); const r = tx.objectStore('messages').get(id); r.onsuccess = () => res(r.result || null); r.onerror = () => res(null); }); }
  async function dbLoad(room) { const db = await openDB(); return new Promise((res) => { const out = []; const tx = db.transaction('messages', 'readonly'); const idx = tx.objectStore('messages').index('room'); const req = idx.openCursor(IDBKeyRange.only(room)); req.onsuccess = (e) => { const cur = e.target.result; if (cur) { out.push(cur.value); cur.continue(); } else res(out); }; req.onerror = () => res(out); }); }

  // ---------- room handling ----------
  function getRoomFromHash() { return new URLSearchParams(location.hash.slice(1)).get('r'); }
  function setRoom(r) { ROOM = r; location.hash = 'r=' + r; }

  // ---------- status ----------
  function setStatus(text, ok) { peerStatus.textContent = text; peerStatus.classList.toggle('ok', !!ok); }
  function refreshStatus() {
    if (peerConnected) setStatus('online', true);
    else if (peerPresent) setStatus('typing… online — connecting', false);
    else setStatus('waiting for your friend to join', false);
  }

  // ---------- rendering ----------
  function scrollDown() { messagesEl.scrollTop = messagesEl.scrollHeight; }
  function ticks(blue) {
    const c = blue ? '#53bdeb' : '#8696a0';
    return `<svg class="ticks" viewBox="0 0 18 11" width="16" height="11"><path d="M0.5 6 L4 9.5 L9 3" fill="none" stroke="${c}" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"/><path d="M6.5 9.5 L11 4 L13 5.5" fill="none" stroke="${c}" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"/></svg>`;
  }
  function appendSystem(text) { const el = document.createElement('div'); el.className = 'sys'; el.textContent = text; messagesEl.appendChild(el); scrollDown(); }
  function appendMessage(m) {
    const wrap = document.createElement('div');
    wrap.className = 'msg ' + (m.sender === 'me' ? 'me' : 'them');
    wrap.dataset.id = m.id;
    let inner = '';
    if (m.kind === 'media') {
      const url = URL.createObjectURL(m.blob);
      if ((m.mediaType || '').startsWith('video')) inner += `<video src="${url}" controls></video>`;
      else if ((m.mediaType || '').startsWith('image')) inner += `<img src="${url}" alt="">`;
      else inner += `<a href="${url}" download="${m.name || 'file'}">📄 ${m.name || 'file'}</a>`;
    } else {
      inner += `<div class="body"></div>`;
    }
    let meta = `<span class="time">${fmtTime(m.ts)}</span>`;
    if (m.sender === 'me') meta += ticks(!!m.read);
    inner += `<span class="meta">${meta}</span>`;
    wrap.innerHTML = inner;
    if (m.kind !== 'media') wrap.querySelector('.body').textContent = m.text || '';
    messagesEl.appendChild(wrap);
    renderedEls[m.id] = wrap;
    scrollDown();
    return wrap;
  }
  function markRead(id) { const el = renderedEls[id]; if (el) { const t = el.querySelector('.ticks'); if (t) t.outerHTML = ticks(true); } }

  // ---------- MQTT signaling ----------
  function signal(msg) { if (mqttClient && mqttClient.connected) mqttClient.publish(SIG(), JSON.stringify(Object.assign({ from: MYID }, msg)), { qos: 0 }); }
  function connectBroker() {
    mqttClient = window.mqtt.connect(BROKERS[brokerIdx], { clientId: 'chatto_' + MYID, clean: true, reconnectPeriod: 3000, connectTimeout: 8000 });
    mqttClient.on('connect', () => { mqttClient.subscribe([SIG(), CHAT()], { qos: 0 }); signal({ hello: true }); refreshStatus(); });
    mqttClient.on('message', (topic, payload) => {
      let msg; try { msg = JSON.parse(payload.toString()); } catch (e) { return; }
      if (msg.from === MYID) return;
      if (topic === SIG()) onSignal(msg); else if (topic === CHAT()) onChatFallback(msg);
    });
    mqttClient.on('error', () => {});
    mqttClient.on('close', () => { if (brokerIdx < BROKERS.length - 1) { brokerIdx++; setTimeout(connectBroker, 600); } });
  }
  function onChatFallback(msg) {
    if (msg.from === MYID) return;
    peerPresent = true; refreshStatus();
    if (msg.t === 'text') { const m = { id: msg.id, room: ROOM, sender: 'them', ts: msg.ts, kind: 'text', text: msg.text }; appendMessage(m); dbSave(m); }
    else if (msg.t === 'typing') showTyping(msg.on);
  }

  // ---------- WebRTC ----------
  function setupPeer() {
    if (!('RTCPeerConnection' in window)) { appendSystem('WebRTC not supported — text-only mode via broker.'); return; }
    pc = new RTCPeerConnection({ iceServers: [{ urls: 'stun:stun.l.google.com:19302' }, { urls: 'stun:stun1.l.google.com:19302' }] });
    pc.onnegotiationneeded = async () => { try { makingOffer = true; await pc.setLocalDescription(); signal({ description: pc.localDescription }); } catch (e) {} finally { makingOffer = false; } };
    pc.onicecandidate = ({ candidate }) => { if (candidate) signal({ candidate }); };
    pc.onconnectionstatechange = () => { if (pc.connectionState === 'failed') appendSystem('Direct connection failed. Text still works via the broker.'); };
    function setupDc(ch) { dc = ch; dc.binaryType = 'arraybuffer'; dc.onopen = () => { peerConnected = true; refreshStatus(); pumpFile(); }; dc.onclose = () => { peerConnected = false; refreshStatus(); }; dc.onmessage = (e) => onData(e.data); }
    setupDataChannel = setupDc;
    pc.ondatachannel = (e) => setupDc(e.channel);
  }
  async function onSignal(msg) {
    if (!pc) return; peerPresent = true; refreshStatus();
    if ((msg.hello || msg.helloAck) && msg.from) {
      remoteId = msg.from;
      if (msg.hello) signal({ helloAck: true });
      if (!roleChosen) {
        // Both sides derive complementary roles from the same pair of client IDs.
        isInitiator = MYID.localeCompare(remoteId) < 0; polite = !isInitiator; roleChosen = true;
        if (isInitiator && setupDataChannel && !dc) setupDataChannel(pc.createDataChannel('chat'));
      }
      return;
    }
    if (!roleChosen) return;
    try {
      if (msg.description) {
        const collision = (msg.description.type === 'offer') && (makingOffer || pc.signalingState !== 'stable');
        ignoreOffer = !polite && collision; if (ignoreOffer) return;
        await pc.setRemoteDescription(msg.description);
        if (pendingCandidates.length) { const queued = pendingCandidates.splice(0); for (const c of queued) await pc.addIceCandidate(c); }
        if (msg.description.type === 'offer') { await pc.setLocalDescription(); signal({ description: pc.localDescription }); }
      } else if (msg.candidate) { if (!pc.remoteDescription) pendingCandidates.push(msg.candidate); else { try { await pc.addIceCandidate(msg.candidate); } catch (err) { if (!ignoreOffer) throw err; } } }
    } catch (e) {}
  }

  // ---------- data channel ----------
  function onData(data) {
    if (typeof data === 'string') {
      let m; try { m = JSON.parse(data); } catch (e) { return; }
      if (m.t === 'text') { const msg = { id: m.id, room: ROOM, sender: 'them', ts: m.ts, kind: 'text', text: m.text }; appendMessage(msg); dbSave(msg); dc.send(JSON.stringify({ t: 'read', id: m.id })); }
      else if (m.t === 'typing') showTyping(m.on);
      else if (m.t === 'filemeta') { incoming[m.id] = { meta: m, parts: [] }; curFileId = m.id; }
      else if (m.t === 'fileend') finalizeFile(m.id);
      else if (m.t === 'read') { dbGet(m.id).then((rec) => { if (rec) { rec.read = true; dbSave(rec); } }); markRead(m.id); }
    } else { if (curFileId && incoming[curFileId]) incoming[curFileId].parts.push(data); }
  }
  function finalizeFile(id) {
    const rec = incoming[id]; if (!rec) return;
    const blob = new Blob(rec.parts, { type: rec.meta.type || 'application/octet-stream' });
    const m = { id, room: ROOM, sender: 'them', ts: Date.now(), kind: 'media', blob, mediaType: rec.meta.type, name: rec.meta.name };
    delete incoming[id]; curFileId = null;
    appendMessage(m); dbSave(m);
    if (dc && dc.readyState === 'open') dc.send(JSON.stringify({ t: 'read', id }));
  }

  // ---------- text ----------
  function sendText() {
    const text = textInput.value.trim(); if (!text) return; textInput.value = '';
    const m = { id: rid(), room: ROOM, sender: 'me', ts: Date.now(), kind: 'text', text };
    appendMessage(m); dbSave(m); updateComposer(); sendTyping(false);
    if (peerConnected && dc && dc.readyState === 'open') dc.send(JSON.stringify({ t: 'text', id: m.id, ts: m.ts, text }));
    else if (mqttClient && mqttClient.connected) mqttClient.publish(CHAT(), JSON.stringify({ t: 'text', from: MYID, id: m.id, ts: m.ts, text }), { qos: 0 });
    else appendSystem('Not connected to the signaling service yet. Your message is saved on this device; retry when connected.');
  }
  let typingTimer = null;
  function sendTyping(on) { const p = JSON.stringify({ t: 'typing', on, from: MYID }); if (peerConnected && dc && dc.readyState === 'open') dc.send(p); else if (mqttClient && mqttClient.connected) mqttClient.publish(CHAT(), p, { qos: 0 }); }
  function showTyping(on) { typingIndicator.classList.toggle('hidden', !on); if (on) scrollDown(); }

  // ---------- media (peer-to-peer, chunked) ----------
  function enqueueFile(file) {
    const m = { id: rid(), room: ROOM, sender: 'me', ts: Date.now(), kind: 'media', blob: file, mediaType: file.type, name: file.name };
    appendMessage(m); dbSave(m);
    fileQ.push(m); pumpFile();
  }
  async function pumpFile() {
    if (sendingFile) return; const m = fileQ.shift(); if (!m) return; sendingFile = true;
    if (peerConnected && dc && dc.readyState === 'open') {
      const buf = await m.blob.arrayBuffer();
      const size = 16384, total = Math.ceil(buf.byteLength / size);
      dc.send(JSON.stringify({ t: 'filemeta', id: m.id, name: m.name, type: m.mediaType, size: m.blob.size, chunks: total }));
      for (let i = 0; i < total; i++) dc.send(buf.slice(i * size, (i + 1) * size));
      dc.send(JSON.stringify({ t: 'fileend', id: m.id }));
    } else {
      setStatus('Media needs both of you online (peer-to-peer)', false);
      appendSystem('Photos/videos are sent peer-to-peer — open the link on the other device to share media.');
    }
    sendingFile = false; pumpFile();
  }

  // ---------- UI wiring ----------
  function updateComposer() { const has = textInput.value.trim().length > 0; $('sendBtn').classList.toggle('hidden', !has); $('micBtn').classList.toggle('hidden', has); }

  function buildEmoji() {
    const E = ['😀','😁','😂','🤣','😊','😍','😘','😎','🤔','😅','😇','🙃','😉','😢','😭','😡','👍','👎','👏','🙏','🔥','💯','❤️','💔','🎉','✨','🌹','😴','🤝','👋','💪','🤩','😜','🥳','😬','🤗','😏','🙄','😱','🤯','😳','💡','⚡','🌟','🍕','☕','🎁','✅','❌','➡️','💬'];
    const p = $('emojiPanel'); E.forEach((e) => { const b = document.createElement('button'); b.textContent = e; b.onclick = () => { textInput.value += e; textInput.focus(); }; p.appendChild(b); });
  }

  $('createBtn').addEventListener('click', () => { setRoom(rid()); enterChat(); openShare(location.href); });
  $('joinBtn').addEventListener('click', () => { let v = (codeInput.value || '').trim(); if (!v) return; const m = v.match(/r=([a-z0-9]+)/i); const code = m ? m[1] : v.replace(/[^a-z0-9]/gi, ''); if (code) { setRoom(code); enterChat(); } });
  codeInput.addEventListener('keydown', (e) => { if (e.key === 'Enter') $('joinBtn').click(); });
  $('backBtn').addEventListener('click', () => { location.href = location.pathname; });
  $('sendBtn').addEventListener('click', sendText);
  $('micBtn').addEventListener('click', () => textInput.focus());
  textInput.addEventListener('keydown', (e) => { if (e.key === 'Enter') sendText(); else { sendTyping(true); clearTimeout(typingTimer); typingTimer = setTimeout(() => sendTyping(false), 1500); } });
  textInput.addEventListener('input', updateComposer);
  $('emojiBtn').addEventListener('click', () => $('emojiPanel').classList.toggle('hidden'));
  $('attachBtn').addEventListener('click', () => $('attachSheet').classList.remove('hidden'));
  $('sheetCancel').addEventListener('click', () => $('attachSheet').classList.add('hidden'));
  document.querySelectorAll('.sheet-item').forEach((b) => b.addEventListener('click', () => {
    const act = b.dataset.act; $('attachSheet').classList.add('hidden');
    if (act === 'media') { $('fileInput').accept = 'image/*,video/*'; } else { $('fileInput').accept = '*/*'; }
    $('fileInput').click();
  }));
  $('fileInput').addEventListener('change', (e) => { const f = e.target.files[0]; if (f) enqueueFile(f); e.target.value = ''; });

  function openShare(url) { shareLink.textContent = url; shareToast.classList.remove('hidden'); }
  $('shareBtn').addEventListener('click', () => { if (ROOM) openShare(location.origin + location.pathname + location.search + '#r=' + ROOM); });
  $('copyLinkBtn').addEventListener('click', () => { navigator.clipboard?.writeText(shareLink.textContent).then(() => { $('copyLinkBtn').textContent = 'Copied!'; setTimeout(() => ($('copyLinkBtn').textContent = 'Copy link'), 1500); }, () => {}); });
  $('closeToastBtn').addEventListener('click', () => shareToast.classList.add('hidden'));
  window.addEventListener('beforeunload', () => { try { signal({ bye: true }); } catch (e) {} });

  // ---------- boot ----------
  async function enterChat() {
    startScreen.classList.add('hidden'); chatScreen.classList.remove('hidden');
    messagesEl.innerHTML = ''; buildEmoji(); updateComposer();
    appendSystem('Private & peer-to-peer. Share the link so your friend can join.');
    const hist = await dbLoad(ROOM); hist.sort((a, b) => a.ts - b.ts).forEach(appendMessage);
    if (hist.length) appendSystem('— restored ' + hist.length + ' saved message(s) —');
    setupPeer(); connectBroker(); refreshStatus();
  }
  const existing = getRoomFromHash();
  if (existing) { setRoom(existing); enterChat(); } else { startScreen.classList.remove('hidden'); }
})();
