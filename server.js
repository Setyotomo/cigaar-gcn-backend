import { Kafka } from 'gcn-kafka';
import express from 'express';
import { createServer } from 'http';
import { Server } from 'socket.io';
import cors from 'cors';
import 'dotenv/config';

// 1. Setup Jembatan WebSocket untuk Dashboard CIGAAR
const app = express();
app.use(cors());
const httpServer = createServer(app);
const io = new Server(httpServer, {
  cors: { origin: "*", methods: ["GET", "POST"] }
});

// Endpoint Keep-Alive agar server Render.com tidak tertidur
app.get('/ping', (req, res) => {
  res.status(200).send('GCN Backend is Awake');
});

io.on('connection', (socket) => {
  console.log(`[CIGAAR] Dashboard UI terhubung: ${socket.id}`);
});

// 2. Setup Klien GCN Kafka menggunakan Variabel Aman (.env)
const kafka = new Kafka({
  client_id: process.env.GCN_CLIENT_ID,
  client_secret: process.env.GCN_CLIENT_SECRET,
});

const consumer = kafka.consumer();

async function startGcnStream() {
  try {
    // Subscribe to topics and receive alerts (Sesuai kode GCN Anda)
    await consumer.subscribe({
      topics: [
        'gcn.notices.icecube.lvk_nu_track_search',
        'gcn.notices.icecube.gold_bronze_track_alerts',
        'gcn.notices.superk.sn_alert',
      ],
    });
    console.log("[CIGAAR] Berhasil berlangganan ke Topik Neutrino NASA GCN");
  } catch (error) {
    if (error.type === 'TOPIC_AUTHORIZATION_FAILED') {
      console.warn('Not all subscribed topics are available');
    } else {
      throw error;
    }
  }

  await consumer.run({
    eachMessage: async (payload) => {
      // Logika asli GCN
      const value = payload.message.value;
      const rawValue = value?.toString();
      
      console.log(`topic=${payload.topic}, offset=${payload.message.offset}`);
      console.log(rawValue);

      // 3. Teruskan payload ke Frontend React
      try {
        const parsedData = JSON.parse(rawValue);
        io.emit('gcn-alert', {
          topic: payload.topic,
          offset: payload.message.offset,
          timestamp: new Date().toISOString(),
          data: parsedData
        });
      } catch (err) {
        console.warn("[CIGAAR] Gagal memparsing format JSON dari Kafka");
      }
    },
  });
}

// 4. Jalankan Server
const PORT = process.env.PORT || 3001;
httpServer.listen(PORT, () => {
  console.log(`[CIGAAR GCN BRIDGE] Server berjalan di port ${PORT}`);
  startGcnStream();
});