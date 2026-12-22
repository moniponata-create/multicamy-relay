const http = require('http');
const { WebSocketServer } = require('ws');
const { URL } = require('url');

const PORT = process.env.PORT || 8080;

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('MultiCamy relay is running\n');
});

const wss = new WebSocketServer({ server });

// rooms: cameraId -> { sender: WebSocket | null, viewers: Set<WebSocket>, awake: boolean }
const rooms = new Map();

function getRoom(cameraId) {
  if (!rooms.has(cameraId)) {
    rooms.set(cameraId, { sender: null, viewers: new Set(), awake: false });
  }
  return rooms.get(cameraId);
}

function getCameraListPayload() {
  const cameras = [];
  for (const [cameraId, room] of rooms.entries()) {
    cameras.push({
      cameraId,
      online: Boolean(room.sender && room.sender.readyState === room.sender.OPEN),
      awake: room.awake,
      viewers: room.viewers.size,
    });
  }
  return JSON.stringify({ type: 'cameras_list', cameras });
}

function broadcastCameraList() {
  const payload = getCameraListPayload();
  for (const client of wss.clients) {
    if (client.readyState === client.OPEN) {
      client.send(payload);
    }
  }
}

function sendControl(ws, type, cameraId) {
  if (ws && ws.readyState === ws.OPEN) {
    ws.send(JSON.stringify({ type, cameraId }));
  }
}

function syncRoomPowerState(cameraId) {
  const room = getRoom(cameraId);
  const shouldWake = room.viewers.size > 0;
  room.awake = shouldWake && Boolean(room.sender && room.sender.readyState === room.sender.OPEN);
  if (room.sender && room.sender.readyState === room.sender.OPEN) {
    sendControl(room.sender, shouldWake ? 'wake' : 'sleep', cameraId);
  }
  broadcastCameraList();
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
    syncRoomPowerState(cameraId);

    ws.on('message', (data, isBinary) => {
      if (!isBinary) return;
      for (const viewer of room.viewers) {
        if (viewer.readyState === viewer.OPEN) {
          viewer.send(data, { binary: true });
        }
      }
    });

    ws.on('close', () => {
      if (room.sender === ws) {
        room.sender = null;
        room.awake = false;
      }
      broadcastCameraList();
    });
  } else {
    room.viewers.add(ws);
    ws.send(getCameraListPayload());
    syncRoomPowerState(cameraId);

    ws.on('message', (rawMsg) => {
      try {
        const msg = JSON.parse(rawMsg.toString());
        if (msg.type === 'wake_all') {
          for (const [id, r] of rooms.entries()) {
            r.awake = true;
            sendControl(r.sender, 'wake', id);
          }
          broadcastCameraList();
        } else if (msg.type === 'wake' && msg.cameraId) {
          const targetId = String(msg.cameraId).trim();
          const targetRoom = getRoom(targetId);
          targetRoom.awake = true;
          sendControl(targetRoom.sender, 'wake', targetId);
          broadcastCameraList();
        } else if (msg.type === 'sleep_all') {
          for (const [id, r] of rooms.entries()) {
            if (r.viewers.size === 0) {
              r.awake = false;
              sendControl(r.sender, 'sleep', id);
            }
          }
          broadcastCameraList();
        }
      } catch (_) {
        // Игнорируем не-JSON служебные сообщения
      }
    });

    ws.on('close', () => {
      room.viewers.delete(ws);
      syncRoomPowerState(cameraId);
    });
  }
});

server.listen(PORT, () => {
  console.log(`WebSocket relay listening on port ${PORT}`);
});
