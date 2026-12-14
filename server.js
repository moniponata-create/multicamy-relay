const http = require('http');
const { WebSocketServer } = require('ws');
const { URL } = require('url');

const PORT = process.env.PORT || 8080;

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('MultiCamy relay is running\n');
});

const wss = new WebSocketServer({ server });

// rooms: cameraId -> { sender: WebSocket | null, viewers: Set<WebSocket> }
const rooms = new Map();

function getRoom(cameraId) {
  if (!rooms.has(cameraId)) {
    rooms.set(cameraId, { sender: null, viewers: new Set() });
  }
  return rooms.get(cameraId);
}

wss.on('connection', (ws, req) => {
  const parsedUrl = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
  const role = parsedUrl.searchParams.get('role');
  const cameraId = (parsedUrl.searchParams.get('cameraId') || 'cam_1').trim();
  const room = getRoom(cameraId);

  if (role === 'sender') {
    if (room.sender && room.sender.readyState === room.sender.OPEN) {
      room.sender.close(1000, 'Replaced by new sender');
    }
    room.sender = ws;
    console.log(`[${cameraId}] Sender connected`);

    ws.on('message', (data, isBinary) => {
      for (const viewer of room.viewers) {
        if (viewer.readyState === viewer.OPEN) {
          viewer.send(data, { binary: isBinary });
        }
      }
    });

    ws.on('close', () => {
      if (room.sender === ws) {
        room.sender = null;
      }
      console.log(`[${cameraId}] Sender disconnected`);
    });
  } else {
    room.viewers.add(ws);
    console.log(`[${cameraId}] Viewer connected (total: ${room.viewers.size})`);

    ws.on('close', () => {
      room.viewers.delete(ws);
      console.log(`[${cameraId}] Viewer disconnected (total: ${room.viewers.size})`);
    });
  }
});

server.listen(PORT, () => {
  console.log(`WebSocket relay listening on port ${PORT}`);
});
