/* Shared progress over a public MQTT broker. One retained message is the operative. */
(function (root) {
  const URL = "wss://broker.hivemq.com:8884/mqtt";
  const TOPIC = "op/k7m3q9v2x8n4p1c6rouamba/progress";

  const enc = new TextEncoder();
  const dec = new TextDecoder();

  function join(parts) {
    let n = 0;
    for (let i = 0; i < parts.length; i++) n += parts[i].length;
    const out = new Uint8Array(n);
    let o = 0;
    for (let i = 0; i < parts.length; i++) {
      out.set(parts[i], o);
      o += parts[i].length;
    }
    return out;
  }
  function encLen(n) {
    const out = [];
    do {
      let d = n % 128;
      n = Math.floor(n / 128);
      if (n > 0) d |= 128;
      out.push(d);
    } while (n > 0);
    return Uint8Array.from(out);
  }
  function field(str) {
    const b = enc.encode(str);
    const out = new Uint8Array(2 + b.length);
    out[0] = (b.length >> 8) & 255;
    out[1] = b.length & 255;
    out.set(b, 2);
    return out;
  }
  function pack(head, body) {
    return join([Uint8Array.from([head]), encLen(body.length), body]);
  }
  function u16(n) {
    return Uint8Array.from([(n >> 8) & 255, n & 255]);
  }

  function connectSharedProgress(handlers) {
    const onMessage = handlers.onMessage || function () {};
    const onStatus = handlers.onStatus || function () {};
    let ws = null;
    let buf = new Uint8Array(0);
    let packetId = 1;
    let pending = null;
    let subscribed = false;
    let pingTimer = null;
    let retryTimer = null;
    let closed = false;
    let attempt = 0;

    function send(bytes) {
      if (ws && ws.readyState === 1) ws.send(bytes);
    }
    function publish(obj) {
      pending = typeof obj === "string" ? obj : JSON.stringify(obj);
      flush();
    }
    function flush() {
      if (!subscribed || pending == null) return;
      const body = pending;
      pending = null;
      const id = packetId++;
      if (packetId > 65535) packetId = 1;
      const payload = enc.encode(body);
      send(pack(0x33, join([field(TOPIC), u16(id), payload])));
    }
    function subscribe() {
      const id = packetId++;
      send(pack(0x82, join([u16(id), field(TOPIC), Uint8Array.from([1])])));
    }
    function takePacket() {
      if (buf.length < 2) return null;
      let mult = 1, value = 0, i = 1, used = 0;
      for (; i < buf.length && used < 4; i++) {
        used++;
        value += (buf[i] & 127) * mult;
        mult *= 128;
        if ((buf[i] & 128) === 0) {
          const total = 1 + used + value;
          if (buf.length < total) return null;
          const packet = buf.slice(0, total);
          buf = buf.slice(total);
          return packet;
        }
      }
      return null;
    }
    function handle(packet) {
      const type = packet[0] >> 4;
      let p = 1;
      for (; p < packet.length; p++) {
        if ((packet[p] & 128) === 0) { p++; break; }
      }
      if (type === 2) {
        const code = packet[packet.length - 1];
        if (code === 0) {
          attempt = 0;
          onStatus(true);
          subscribe();
          subscribed = true;
          flush();
          clearInterval(pingTimer);
          pingTimer = setInterval(function () { send(Uint8Array.from([0xC0, 0x00])); }, 25000);
        }
        return;
      }
      if (type !== 3) return;
      const qos = (packet[0] >> 1) & 3;
      const tLen = (packet[p] << 8) | packet[p + 1];
      p += 2 + tLen;
      if (qos > 0) {
        const id = (packet[p] << 8) | packet[p + 1];
        p += 2;
        send(pack(0x40, u16(id)));
      }
      const text = dec.decode(packet.slice(p));
      if (!text) return;
      try { onMessage(JSON.parse(text)); } catch (e) {}
    }
    function pump() {
      let packet;
      while ((packet = takePacket())) handle(packet);
    }
    function open() {
      if (closed) return;
      try { ws = new WebSocket(URL, ["mqtt"]); }
      catch (e) { schedule(); return; }
      ws.binaryType = "arraybuffer";
      ws.onopen = function () {
        const id = "op" + Math.random().toString(36).slice(2, 12);
        const body = join([
          field("MQTT"),
          Uint8Array.from([4, 0x02, 0x00, 60]),
          field(id)
        ]);
        send(pack(0x10, body));
      };
      ws.onmessage = function (ev) {
        const chunk = new Uint8Array(ev.data);
        const next = new Uint8Array(buf.length + chunk.length);
        next.set(buf, 0);
        next.set(chunk, buf.length);
        buf = next;
        pump();
      };
      ws.onerror = function () {};
      ws.onclose = function () {
        subscribed = false;
        onStatus(false);
        clearInterval(pingTimer);
        schedule();
      };
    }
    function schedule() {
      if (closed) return;
      clearTimeout(retryTimer);
      attempt = Math.min(attempt + 1, 6);
      retryTimer = setTimeout(open, Math.min(15000, 800 * attempt));
    }
    open();
    return { publish: publish };
  }

  root.connectSharedProgress = connectSharedProgress;
})(typeof globalThis !== "undefined" ? globalThis : this);
