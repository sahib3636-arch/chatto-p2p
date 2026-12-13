/* global mqtt */
(function () {
  'use strict';

  // ---------- helpers ----------
  const $ = (id) => document.getElementById(id);
  const rid = () => Math.random().toString(36).slice(2, 10);
  const fmtTime = (ts) => new Date(ts || Date.now()).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
  function hashCode(s) { let h = 0; for (let i = 0; i < s.length; i++) h = (h * 31 + s.charCodeAt(i)) | 0; return Math.abs(h); }

  const MYID = rid();
  // Public, no-account MQTT brokers used ONLY for matchmaking/signaling.
  const BROKERS = ['wss://broker.emqx.io:8084/mqtt', 'wss://broker.hivemq.com:8884/mqtt'];
  let brokerIdx = 0;

  let ROOM = null;
  let mqtt = null;
  let pc = null, dc = null;
  let makingOffer = false, ignoreOffer = false, peerConnected = false, peerPresent = false;
  let isInitiator = false, polite = false;

  const SIG = () => `chatto/${ROOM}/sig`;
  const CHAT = () => `chatto/${ROOM}/chat`;

  // ---------- DOM ----------
  const startScreen = $('startScreen'), chatScreen = $('chatScreen');
  const messagesEl = $('messages'), textInput = $('textInput'), sendBtn = $('sendBtn');
  const attachBtn = $('attachBtn'), fileInput = $('fileInput');
  const peerStatus = $('peerStatus'), typingIndicator = $('typingIndicator');
  const shareToast = $('shareToast'), shareLink = $('shareLink'), codeInput = $('codeInput');

  // ---------- room handling ----------
  function getRoomFromHash() { return new URLSearchParams(location.hash.slice(1)).get('r'); }
  function setRoom(r) { ROOM = r; location.hash = 'r=' + r; }

  // ---------- status ----------
  function setStatus(text, ok) { peerStatus.textContent = text; peerStatus.classList.toggle('ok', !!ok); }
  function refreshStatus() {
    if (peerConnected) setStatus('Connected · peer-to-peer 🔒', true);
    else if (peerPresent) setStatus('Friend is online — connecting…', false);
    else setStatus('Waiting for your friend to open the link…', false);
  }

  // ---------- message rendering ----------
  function scrollDown() { messagesEl.scrollTop = messagesEl.scrollHeight; }
  function appendSystem(text) {
    const el = document.createElement('div'); el.className = 'system'; el.textContent = text;
    messagesEl.appendChild(el); scrollDown();
  }
  function appendMessage(m, mine) {
    const wrap = document.createElement('div');
    wrap.className = 'msg ' + (mine ? 'me' : 'them');
    if (m.type === 'image' || m.type === 'video') {
      const media = document.createElement(m.type);
      media.src = m.url; media.controls = m.type === 'video';
      wrap.appendChild(media);
    } else {
      const t = document.createElement('div'); t.textContent = m.text || ''; wrap.appendChild(t);
    }
    const time = document.createElement('span'); time.className = 'time'; time.textContent = fmtTime(m.ts); wrap.appendChild(time);
    messagesEl.appendChild(wrap); scrollDown();
    return wrap;
  }

  // ---------- local history (text only; media is session-live) ----------
  function saveText(m) {
    try {
      const key = 'chatto:' + ROOM;
      const arr = JSON.parse(localStorage.getItem(key) || '[]');
      if (!arr.find((x) => x.id === m.id)) { arr.push({ id: m.id, senderId: m.senderId, ts: m.ts, text: m.text }); localStorage.setItem(key, JSON.stringify(arr.slice(-200))); }
    } catch (e) {}
  }
  function restoreHistory() {
    try {
      const arr = JSON.parse(localStorage.getItem('chatto:' + ROOM) || '[]');
      arr.forEach((m) => { if (m.text) appendMessage({ id: m.id, senderId: m.senderId, ts: m.ts, text: m.text }, m.senderId === 'me'); });
    } catch (e) {}
  }

  // ---------- MQTT signaling ----------
  function signal(msg) { if (mqtt && mqtt.connected) mqtt.publish(SIG(), JSON.stringify(Object.assign({ from: MYID }, msg)), { qos: 0 }); }

  function connectBroker() {
    mqtt = mqttLib.connect(BROKERS[brokerIdx], { clientId: 'chatto_' + MYID, clean: true, reconnectPeriod: 3000, connectTimeout: 8000 });
    mqtt.on('connect', () => { mqtt.subscribe([SIG(), CHAT()], { qos: 0 }); signal({ hello: true }); refreshStatus(); });
    mqtt.on('message', (topic, payload) => {
      let msg; try { msg = JSON.parse(payload.toString()); } catch (e) { return; }
      if (msg.from === MYID) return;
      if (topic === SIG()) onSignal(msg);
      else if (topic === CHAT()) onChatFallback(msg);
    });
    mqtt.on('error', () => {});
    mqtt.on('close', () => { if (brokerIdx < BROKERS.length - 1) { brokerIdx++; setTimeout(connectBroker, 600); } });
  }

  function onChatFallback(msg) {
    if (msg.from === MYID) return;
    peerPresent = true; refreshStatus();
    if (msg.t === 'text') { appendMessage({ id: msg.id, senderId: 'them', ts: msg.ts, text: msg.text }, false); saveText({ id: msg.id, senderId: 'them', ts: msg.ts, text: msg.text }); }
    else if (msg.t === 'typing') { showTyping(msg.on); }
  }

  // ---------- WebRTC ----------
  function setupPeer() {
    if (!('RTCPeerConnection' in window)) { appendSystem('WebRTC not supported in this browser — text-only mode via broker.'); return; }
    isInitiator = (hashCode(ROOM) % 2) === 0;
    polite = !isInitiator;
    pc = new RTCPeerConnection({ iceServers: [{ urls: 'stun:stun.l.google.com:19302' }, { urls: 'stun:stun1.l.google.com:19302' }] });

    pc.onnegotiationneeded = async () => {
      try { makingOffer = true; await pc.setLocalDescription(); signal({ description: pc.localDescription }); }
      catch (e) { console.error(e); } finally { makingOffer = false; }
    };
    pc.onicecandidate = ({ candidate }) => { if (candidate) signal({ candidate }); };
    pc.onconnectionstatechange = () => { if (pc.connectionState === 'failed') appendSystem('Direct connection failed. Text still works via the broker.'); };

    function setupDc(ch) {
      dc = ch; dc.binaryType = 'arraybuffer';
      dc.onopen = () => { peerConnected = true; refreshStatus(); pumpFile(); };
      dc.onclose = () => { peerConnected = false; refreshStatus(); };
      dc.onmessage = (e) => onData(e.data);
    }
    if (isInitiator) { const ch = pc.createDataChannel('chat'); setupDc(ch); }
    else { pc.ondatachannel = (e) => setupDc(e.channel); }
  }

  async function onSignal(msg) {
    if (!pc) return;
    peerPresent = true; refreshStatus();
    try {
      if (msg.description) {
        const offerCollision = (msg.description.type === 'offer') && (makingOffer || pc.signalingState !== 'stable');
        ignoreOffer = !polite && offerCollision;
        if (ignoreOffer) return;
        await pc.setRemoteDescription(msg.description);
        if (msg.description.type === 'offer') { await pc.setLocalDescription(); signal({ description: pc.localDescription }); }
      } else if (msg.candidate) {
        try { await pc.addIceCandidate(msg.candidate); } catch (err) { if (!ignoreOffer) throw err; }
      }
    } catch (e) { console.error('signal error', e); }
  }

  // ---------- data channel messaging ----------
  const incoming = {}; let curFileId = null;
  function onData(data) {
    if (typeof data === 'string') {
      let m; try { m = JSON.parse(data); } catch (e) { return; }
      if (m.t === 'text') { appendMessage({ id: m.id, senderId: 'them', ts: m.ts, text: m.text }, false); saveText({ id: m.id, senderId: 'them', ts: m.ts, text: m.text }); }
      else if (m.t === 'typing') { showTyping(m.on); }
      else if (m.t === 'filemeta') { incoming[m.id] = { meta: m, parts: [] }; curFileId = m.id; incoming[m.id].el = appendMessage({ id: m.id, senderId: 'them', ts: Date.now(), text: 'receiving ' + (m.name || 'file') + '…' }, false); }
      else if (m.t === 'fileend') { finalizeFile(m.id); }
    } else {
      if (curFileId && incoming[curFileId]) incoming[curFileId].parts.push(data);
    }
  }
  function finalizeFile(id) {
    const rec = incoming[id]; if (!rec) return;
    const blob = new Blob(rec.parts, { type: rec.meta.type || 'application/octet-stream' });
    const url = URL.createObjectURL(blob);
    if (rec.el) {
      rec.el.innerHTML = '';
      const media = document.createElement(rec.meta.type.startsWith('video') ? 'video' : 'img');
      media.src = url; media.controls = rec.meta.type.startsWith('video');
      rec.el.appendChild(media);
      const t = document.createElement('span'); t.className = 'time'; t.textContent = fmtTime(Date.now()); rec.el.appendChild(t);
    }
    delete incoming[id]; curFileId = null;
  }

  function sendText() {
    const text = textInput.value.trim(); if (!text) return;
    textInput.value = '';
    const msg = { t: 'text', id: rid(), ts: Date.now(), text };
    appendMessage({ id: msg.id, senderId: 'me', ts: msg.ts, text }, true); saveText({ id: msg.id, senderId: 'me', ts: msg.ts, text });
    sendTyping(false);
    if (peerConnected && dc && dc.readyState === 'open') dc.send(JSON.stringify(msg));
    else { mqtt.publish(CHAT(), JSON.stringify(Object.assign({ from: MYID }, msg)), { qos: 0 }); setStatus('Sent via broker (text-only fallback)', false); }
  }

  let typingTimer = null;
  function sendTyping(on) {
    const payload = JSON.stringify({ t: 'typing', on, from: MYID });
    if (peerConnected && dc && dc.readyState === 'open') dc.send(payload);
    else if (mqtt && mqtt.connected) mqtt.publish(CHAT(), payload, { qos: 0 });
  }
  function showTyping(on) { typingIndicator.classList.toggle('hidden', !on); if (on) scrollDown(); }

  // ---------- file sending (P2P, chunked) ----------
  const fileQ = []; let sendingFile = false;
  function enqueueFile(file) {
    const preview = appendMessage({ id: rid(), senderId: 'me', ts: Date.now(), type: file.type.startsWith('video') ? 'video' : 'image', url: URL.createObjectURL(file), name: file.name }, true);
    fileQ.push({ file, preview });
    pumpFile();
  }
  async function pumpFile() {
    if (sendingFile) return;
    const job = fileQ.shift(); if (!job) return;
    sendingFile = true;
    const { file, preview } = job;
    const id = rid();
    if (peerConnected && dc && dc.readyState === 'open') {
      const buf = await file.arrayBuffer();
      const size = 16384, total = Math.ceil(buf.byteLength / size);
      const meta = { t: 'filemeta', id, name: file.name, type: file.type, size: file.size, chunks: total };
      dc.send(JSON.stringify(meta));
      for (let i = 0; i < total; i++) dc.send(buf.slice(i * size, (i + 1) * size));
      dc.send(JSON.stringify({ t: 'fileend', id }));
    } else {
      if (preview) preview.querySelector('img, video').style.opacity = '.4';
      appendSystem('Media is sent peer-to-peer — both of you must be online to share photos/videos.');
      setStatus('Peer not connected — media needs P2P', false);
    }
    sendingFile = false; pumpFile();
  }

  // ---------- wire up UI ----------
  sendBtn.addEventListener('click', sendText);
  textInput.addEventListener('keydown', (e) => {
    if (e.key === 'Enter') sendText();
    else { sendTyping(true); clearTimeout(typingTimer); typingTimer = setTimeout(() => sendTyping(false), 1500); }
  });
  attachBtn.addEventListener('click', () => fileInput.click());
  fileInput.addEventListener('change', (e) => { const f = e.target.files[0]; if (f) enqueueFile(f); fileInput.value = ''; });

  async function startNewChat() {
    setRoom(rid());
    enterChat();
    openShare(location.href);
  }
  function joinByCode() {
    let val = (codeInput.value || '').trim(); if (!val) return;
    const m = val.match(/r=([a-z0-9]+)/i);
    const code = m ? m[1] : val.replace(/[^a-z0-9]/gi, '');
    if (code) { setRoom(code); enterChat(); }
  }
  $('createBtn').addEventListener('click', startNewChat);
  $('joinBtn').addEventListener('click', joinByCode);
  codeInput.addEventListener('keydown', (e) => { if (e.key === 'Enter') joinByCode(); });
  $('backBtn').addEventListener('click', () => { location.href = location.pathname; });

  function openShare(url) { shareLink.textContent = url; shareToast.classList.remove('hidden'); }
  $('shareBtn').addEventListener('click', () => { if (ROOM) openShare(location.origin + location.pathname + location.search + '#r=' + ROOM); });
  $('copyLinkBtn').addEventListener('click', () => {
    navigator.clipboard?.writeText(shareLink.textContent).then(() => { $('copyLinkBtn').textContent = 'Copied!'; setTimeout(() => ($('copyLinkBtn').textContent = 'Copy link'), 1500); }, () => {});
  });
  $('closeToastBtn').addEventListener('click', () => shareToast.classList.add('hidden'));

  window.addEventListener('beforeunload', () => { try { signal({ bye: true }); } catch (e) {} });

  // ---------- boot ----------
  function enterChat() {
    startScreen.classList.add('hidden'); chatScreen.classList.remove('hidden');
    messagesEl.innerHTML = '';
    appendSystem('Private & peer-to-peer. Share the link so your friend can join.');
    restoreHistory();
    setupPeer();
    connectBroker();
    refreshStatus();
  }

  const existing = getRoomFromHash();
  if (existing) { setRoom(existing); enterChat(); }
  else { startScreen.classList.remove('hidden'); }
})();
