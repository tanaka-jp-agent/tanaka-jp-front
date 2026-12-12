const http = require("http");
const net = require("net");
const { WebSocketServer } = require("ws");
const UUID = process.env.FRONT_UUID || "00000000-0000-0000-0000-000000000000";
const PORT = process.env.PORT || 10000;
const server = http.createServer((req, res) => {
  res.writeHead(200, { "content-type": "text/plain" });
  res.end("ok");
});
const wss = new WebSocketServer({ server });
wss.on("connection", (ws) => {
  let remote = null;
  let queue = [];
  const cleanup = () => {
    try { if (remote) remote.destroy(); } catch (e) {}
    remote = null;
    try { ws.close(); } catch (e) {}
  };
  ws.on("message", (data) => {
    const buf = Buffer.isBuffer(data) ? data : Buffer.from(data);
    if (remote) {
      if (remote.writable) remote.write(buf);
      else queue.push(buf);
      return;
    }
    try {
      if (buf.length < 24 || buf[0] !== 0) { cleanup(); return; }
      const hb = buf.slice(1, 17).toString("hex");
      const uuid = hb.slice(0, 8) + "-" + hb.slice(8, 12) + "-" + hb.slice(12, 16) + "-" + hb.slice(16, 20) + "-" + hb.slice(20);
      if (uuid.toLowerCase() !== UUID.toLowerCase()) { cleanup(); return; }
      let idx = 17;
      const addonLen = buf[idx]; idx += 1 + addonLen;
      const cmd = buf[idx]; idx += 1;
      const port = (buf[idx] << 8) | buf[idx + 1]; idx += 2;
      const atype = buf[idx]; idx += 1;
      let host = "";
      if (atype === 1) { host = [...buf.slice(idx, idx + 4)].join("."); idx += 4; }
      else if (atype === 2) { const l = buf[idx]; idx += 1; host = buf.slice(idx, idx + l).toString(); idx += l; }
      else if (atype === 3) {
        const parts = [];
        for (let i = 0; i < 8; i++) parts.push(((buf[idx + i * 2] << 8) | buf[idx + i * 2 + 1]).toString(16));
        host = parts.join(":"); idx += 16;
      } else { cleanup(); return; }
      if (cmd !== 1 || idx > buf.length) { cleanup(); return; }
      const payload = buf.slice(idx);
      remote = net.connect({ host, port }, () => {
        ws.send(Buffer.from([buf[0], 0]));
        if (payload.length > 0) remote.write(payload);
        for (const q of queue) remote.write(q);
        queue = [];
      });
      remote.on("data", (chunk) => {
        if (ws.readyState === ws.OPEN) ws.send(chunk);
      });
      remote.on("error", cleanup);
      remote.on("close", cleanup);
    } catch (e) { cleanup(); }
  });
  ws.on("close", cleanup);
  ws.on("error", cleanup);
});
if (require.main === module) {
  server.listen(PORT, () => console.log("listening on", PORT));
}




module.exports = server;

