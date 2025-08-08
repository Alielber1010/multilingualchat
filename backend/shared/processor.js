const { Kafka } = require('kafkajs');
const { MongoClient } = require('mongodb');
const io = require('socket.io-client');
const express = require('express');
const cors = require('cors');
require('dotenv').config();

// Connect to API Gateway's Socket.IO
const socket = io(process.env.API_GATEWAY_URL || 'http://localhost:5000');

const kafkaBrokers = (process.env.KAFKA_BROKERS || 'localhost:9092').split(',').map(v => v.trim());
const kafka = new Kafka({
  clientId: 'message-processor',
  brokers: kafkaBrokers
});

const consumer = kafka.consumer({ groupId: 'processor-group' });
const admin = kafka.admin();




// MongoDB connection (non-fatal if it fails)
let db;
async function connectMongo() {
  const mongoUrl = process.env.MONGODB_URL;
  if (!mongoUrl) {
    console.warn('MONGODB_URL is not set. Proceeding without database.');
    return;
  }
  try {
    const insecure = String(process.env.MONGODB_TLS_INSECURE || '').toLowerCase() === 'true';
    const forceTls = String(process.env.MONGODB_TLS || '').toLowerCase() === 'true';
    const isSrv = /^mongodb\+srv:/i.test(mongoUrl);
    const mongoOpts = {
      serverSelectionTimeoutMS: 10000,
      retryWrites: true,
      serverApi: { version: '1' },
    };
    if (!isSrv) {
      if (forceTls) Object.assign(mongoOpts, { tls: true });
      if (insecure) Object.assign(mongoOpts, { tls: true, tlsAllowInvalidCertificates: true });
    }
    const client = new MongoClient(mongoUrl, mongoOpts);
    await client.connect();

    // Determine DB name: prefer MONGODB_DB, else take from URI path, else default
    let dbName = process.env.MONGODB_DB;
    if (!dbName) {
      try {
        const path = mongoUrl.replace(/^mongodb\+srv:/, 'mongodb:');
        const url = new URL(path);
        dbName = (url.pathname || '').replace(/^\//, '') || 'multilingual-chat';
      } catch (_) {
        dbName = 'multilingual-chat';
      }
    }
    db = client.db(dbName);

    // Ping to verify and create index for history reads
    await db.command({ ping: 1 });
    await db.collection('messages').createIndex({ roomId: 1, timestamp: -1 });
    console.log(`Connected to MongoDB (db: ${dbName})`);
  } catch (err) {
    console.error('Mongo connection failed:', err && err.message ? err.message : err);
    console.warn('Continuing without database. Messages will still be emitted to clients.');
    db = undefined;
  }
}




async function startProcessor() {
  await connectMongo();
  await admin.connect();
  await admin.createTopics({
    topics: [
      { topic: 'processed-messages', numPartitions: 1, replicationFactor: 1 }
    ],
    waitForLeaders: true
  });
  await consumer.connect();
  await consumer.subscribe({ topic: 'processed-messages' });

  await consumer.run({
    eachMessage: async ({ message }) => {
      const messageData = JSON.parse(message.value.toString());
      console.log('Consumed from processed-messages:', messageData);

      const emitAfterSave = String(process.env.EMIT_AFTER_SAVE || '').toLowerCase() === 'true';

      const doEmit = () => {
        try {
          socket.emit('new-message', {
            roomId: messageData.roomId,
            message: messageData
          });
          console.log('Emitted new-message to gateway for room:', messageData.roomId);
        } catch (emitError) {
          console.error('Socket emit error:', emitError);
        }
      };

      if (emitAfterSave && db) {
        try {
          await db.collection('messages').insertOne(messageData);
          console.log('Message processed and saved:', messageData.id);
        } catch (dbError) {
          console.error('Database save error:', dbError && dbError.message ? dbError.message : dbError);
        }
        doEmit();
      } else {
        doEmit();
        if (db) {
          try {
            await db.collection('messages').insertOne(messageData);
            console.log('Message processed and saved:', messageData.id);
          } catch (dbError) {
            console.error('Database save error:', dbError && dbError.message ? dbError.message : dbError);
          }
        }
      }
    },
  });

  // minimal read API for history
  const app = express();
  app.use(cors());
  app.get('/history', async (req, res) => {
    try {
      if (!db) return res.status(503).json({ error: 'DB unavailable' });
      const roomId = String(req.query.roomId || '').trim();
      const limit = Math.min(200, Math.max(1, Number(req.query.limit) || 50));
      const beforeIso = req.query.before ? new Date(String(req.query.before)) : null;
      if (!roomId) return res.status(400).json({ error: 'roomId required' });
      const query = { roomId };
      if (beforeIso && !isNaN(beforeIso.getTime())) query.timestamp = { $lt: beforeIso.toISOString() };
      const docs = await db.collection('messages')
        .find(query, { projection: { _id: 0 } })
        .sort({ timestamp: -1 })
        .limit(limit)
        .toArray();
      res.json(docs.reverse());
    } catch (e) {
      console.error('History API error:', e);
      res.status(500).json({ error: 'Failed to fetch history' });
    }
  });
  const port = Number(process.env.PROCESSOR_HTTP_PORT || 5100);
  app.listen(port, () => console.log(`Processor history API on ${port}`));
}

startProcessor().catch(console.error);