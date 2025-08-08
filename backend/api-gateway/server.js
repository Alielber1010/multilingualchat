const express = require('express');
const { Kafka } = require('kafkajs');
const http = require('http');
const socketIo = require('socket.io');
const cors = require('cors');
require('dotenv').config();


const app = express();

const server = http.createServer(app);
const io = socketIo(server, {
  cors: {
    origin: "http://localhost:3000",
    methods: ["GET", "POST"]
  }
}); //initiate server creates Socket.IO server attached to your HTTP server




// Middleware
app.use(cors());
app.use(express.json());




// Kafka setup
const kafkaBrokers = (process.env.KAFKA_BROKERS || 'localhost:9092').split(',').map(v => v.trim());
const kafka = new Kafka({
  clientId: 'api-gateway',
  brokers: kafkaBrokers
});

const producer = kafka.producer();//producer initialize
const admin = kafka.admin();

// Initialize Kafka
async function startKafka() {
  await admin.connect();
  await admin.createTopics({
    topics: [
      { topic: 'chat-messages', numPartitions: 1, replicationFactor: 1 }
    ],
    waitForLeaders: true
  });
  await producer.connect(); // Establishes connection between producer and Kafka broker
  console.log('Kafka producer connected');
}




// API Routes and send message to kafka topic: chat-messages 
app.post('/api/messages', async (req, res) => {
  try {
    const { message, userId, roomId, language } = req.body; //destruct the variables from th client req.body 
    
    // include the  vairables in messageData 
    const messageData = {
      id: Date.now().toString(),
      message,
      userId,
      roomId,
      language,
      timestamp: new Date().toISOString()
    };

    // Send to Kafka topic: chat-messages  
    const result = await producer.send({
      topic: 'chat-messages',// sending message to topic: chat-messages 
      messages: [{ 
        key: roomId, // key is used to group messages by roomId
        value: JSON.stringify(messageData) // value is the mes sage data
      }]});
    console.log('Produced to chat-messages:', JSON.stringify(result));


    // send respones to the client 
    res.json({ success: true, messageId: messageData.id }); 
    
  } catch (error) {
    console.error('Error sending message:', error);
    res.status(500).json({ error: 'Failed to send message' });
  }
});





// Socket.IO for real-time updates
io.on('connection', (socket) => {
//Listens for new client connections
//Each user gets unique socket.id
//Runs this code block for every new connection


  socket.on('join-room', (roomId) => {
    socket.join(roomId);
  });
//Listens for 'join-room' event from client
//Adds user to a specific chat room
//Now they'll receive messages sent to that room


  // Receive from processor service and broadcast to room clients
  socket.on('new-message', ({ roomId, message }) => {
    if (!roomId || !message) return;
    io.to(roomId).emit('new-message', { roomId, message });
  });

  socket.on('disconnect', () => {
    console.log('User disconnected:', socket.id);
//Runs when user closes browser/loses connection\
// Socket.IO automatically removes them from all rooms
  });
});

startKafka().then(() => {
  const port = Number(process.env.PORT) || 5000;
  server.listen(port, () => {
    console.log(`API Gateway running on port ${port}`);
  });
});

// Simple Kafka health endpoints
app.get('/health/kafka', async (req, res) => {
  try {
    const meta = await admin.fetchTopicMetadata();
    res.json({ ok: true, brokers: kafkaBrokers, topics: meta.topics.map(t => t.name) });
  } catch (e) {
    res.status(500).json({ ok: false, error: (e && e.message) || String(e) });
  }
});

app.get('/health/topics', async (req, res) => {
  try {
    const topics = await admin.listTopics();
    res.json({ topics });
  } catch (e) {
    res.status(500).json({ error: (e && e.message) || String(e) });
  }
});

// History endpoint removed from API; provided by processor service