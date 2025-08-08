<img width="1168" height="908" alt="image" src="https://github.com/user-attachments/assets/9cbc6c3d-900d-4a4b-b49f-662d2bdd5dce" />

## Multilingual Chat - Dev Guide

### Prerequisites
- Docker Desktop
- Node.js 18+

### Start Infra (Kafka, Zookeeper, Mongo, Kafka UI)
```bash
npm run docker:up
```
Kafka UI: `http://localhost:8080` (cluster: local)

### Environment Variables
- `backend/api-gateway`: `KAFKA_BROKERS`, `PORT`
- `backend/translation-service`: `KAFKA_BROKERS`, `GOOGLE_TRANSLATE_API_KEY`
- `backend/shared`: `KAFKA_BROKERS`, `MONGODB_URL`, `API_GATEWAY_URL`

Example values:
```
KAFKA_BROKERS=localhost:9092
MONGODB_URL=mongodb://localhost:27017
API_GATEWAY_URL=http://localhost:5000
GOOGLE_TRANSLATE_API_KEY=YOUR_KEY
```

### Start Services (dev)
Run in separate terminals:
```bash
npm run dev:api
npm run dev:translator
npm run dev:processor
npm run dev:frontend
```

### Topics
- `chat-messages`: API → Translator
- `processed-messages`: Translator → Processor

Topics are auto-created by services at startup.

### Health/Debug
- API: `GET http://localhost:5000/health/kafka` and `/health/topics`
- Kafka UI: `http://localhost:8080` → view brokers, topics, partitions, and live messages

### Message Flow
1. Frontend POST `/api/messages` → produces to `chat-messages`
2. Translation service consumes, calls Google Translate, produces to `processed-messages`
3. Processor saves to Mongo and emits Socket.IO `new-message` to room
4. API Gateway broadcasts `new-message` to room clients

### Troubleshooting
- Ensure Docker cluster is up (`npm run docker:up`)
- Verify API `/health/kafka` returns topics
- Use Kafka UI to check if `chat-messages` and `processed-messages` have new records

