require('dotenv').config();
  const mqtt = require('mqtt');
  const express = require('express');
  const { MongoClient } = require('mongodb');

  const app = express();
  const port = process.env.PORT || 3000;
  app.use(express.json());

  const brokerUrl = process.env.MQTT_BROKER_URL || 'mqtt://broker.hivemq.com';
  const topics = ['agro/sensors/humidity', 'agro/sensors/temperature'];
  const clientId = `backend-${Math.random().toString(16).slice(3)}`;
  const client = mqtt.connect(brokerUrl, { clientId });

  const mongoUrl = process.env.MONGO_URL || 'mongodb://localhost:27017';
  const dbName = 'agro_iot';
  let db;

  (async () => {
    try {
      const mongoClient = await MongoClient.connect(mongoUrl);
      db = mongoClient.db(dbName);
      console.log('Connected to MongoDB');

      client.on('connect', () => {
        console.log('Backend connected to MQTT broker');
        client.subscribe(topics, (err) => {
          if (!err) {
            console.log(`Subscribed to topics: ${topics.join(', ')}`);
          } else {
            console.error('Subscription error:', err);
          }
        });
      });

      client.on('message', async (topic, message) => {
        try {
          const data = JSON.parse(message.toString());
          console.log(`Received from ${topic}:`, data);

          if (db) {
            const result = await db.collection('sensor_data').insertOne({
              ...data,
              topic,
              receivedAt: new Date(),
            });
            console.log(`Data saved to MongoDB for ${topic}, inserted ID:`, result.insertedId);
          } else {
            console.error('Database not initialized');
          }
        } catch (err) {
          console.error(`Error processing message from ${topic}:`, err);
        }
      });

      client.on('error', (err) => {
        console.error('MQTT error:', err);
      });
    } catch (err) {
      console.error('MongoDB connection error:', err);
    }
  })();

  app.get('/api/sensors', async (req, res) => {
    if (db) {
      try {
        const data = await db.collection('sensor_data').find().sort({ receivedAt: -1 }).limit(10).toArray();
        res.json(data);
      } catch (err) {
        res.status(500).json({ error: 'Failed to fetch data' });
      }
    } else {
      res.status(503).json({ error: 'Database not connected' });
    }
  });

  app.listen(port, () => {
    console.log(`Server running on http://localhost:${port}`);
  });