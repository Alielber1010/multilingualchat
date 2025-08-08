const { Kafka } = require('kafkajs');
const { Translate } = require('@google-cloud/translate').v2;
require('dotenv').config();

// Google Translate client (SDK used as fallback)
const translate = new Translate({ key: process.env.GOOGLE_TRANSLATE_API_KEY });

if (!process.env.GOOGLE_TRANSLATE_API_KEY) {
  console.warn('GOOGLE_TRANSLATE_API_KEY is not set.');
}

// Kafka setup
const kafkaBrokers = (process.env.KAFKA_BROKERS || 'localhost:9092').split(',').map(v => v.trim());
const kafka = new Kafka({
  clientId: 'translation-service',
  brokers: kafkaBrokers
}); 

const consumer = kafka.consumer({ groupId: 'translation-group' }); // consume from chat-message
const producer = kafka.producer(); // produce to translated-message
const admin = kafka.admin();


async function startTranslationService() {

  await admin.connect();
  await admin.createTopics({
    topics: [
      { topic: 'chat-messages', numPartitions: 1, replicationFactor: 1 },
      { topic: 'processed-messages', numPartitions: 1, replicationFactor: 1 }
    ],
    waitForLeaders: true
  });
  await consumer.connect();
  await producer.connect();

  // Translation consuming from the chat-message 
  await consumer.subscribe({ topic: 'chat-messages' }); //API-Consumer takes messages to trasnalte 
  console.log('Translator subscribed to chat-messages');


  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const messageData = JSON.parse(message.value.toString());

      try {
        const targetLanguages = (process.env.TARGET_LANGS || 'en,es,fr,de,zh,ar,ms,hi')
          .split(',')
          .map(l => l.trim());
        const translations = {};
        for (const lang of targetLanguages) {
          try {
            const apiKey = process.env.GOOGLE_TRANSLATE_API_KEY;
            if (apiKey) {
              const url = 'https://translation.googleapis.com/language/translate/v2?key=' + encodeURIComponent(apiKey);
              const body = { q: messageData.message, target: lang };
              const resp = await fetch(url, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify(body)
              });
              if (resp.ok) {
                const data = await resp.json();
                translations[lang] = data?.data?.translations?.[0]?.translatedText || messageData.message;
                continue;
              }
            }
            const [translation] = await translate.translate(messageData.message, lang);
            translations[lang] = translation;
          } catch (err) {
            translations[lang] = messageData.message;
          }
        }

        // Send translated message to processed topic
        const processedMessage = {
          ...messageData,
          translations,
          processed: true
        };

        await producer.send({
          topic: 'processed-messages',
          messages: [{
            key: messageData.roomId,
            value: JSON.stringify(processedMessage)
          }]
        });
        

      } catch (error) {
        console.error('Translation error:', error?.message || error);
      }
    },
  });
}

startTranslationService().catch(console.error);