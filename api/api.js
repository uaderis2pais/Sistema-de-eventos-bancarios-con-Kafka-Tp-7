import express from 'express';
import cors from 'cors';
import { Kafka } from 'kafkajs';
import { v4 as uuidv4 } from 'uuid';

const app = express();
app.use(express.json());
app.use(cors({
    origin: '*', //si pongo el 'http://localhost:3001' lo restringe solo a ese origen
    methods: ['GET', 'POST'],
    allowedHeaders: ['Content-Type']
}));


const kafka = new Kafka({
    clientId: 'api-service',
    brokers: [process.env.KAFKA_BROKER || 'localhost:9092']
});

const producer = kafka.producer();
await producer.connect();

app.post('/transactions', async (req, res) => {
    const transactionId = uuidv4();
    const { fromAccount, toAccount, amount, currency, userId } = req.body;

    const event = {
    type: 'TransactionInitiated',
    transactionId,
    fromAccount,
    toAccount,
    amount,
    currency,
    userId,
    timestamp: new Date().toISOString()
    };

    await producer.send({
    topic: 'txn.commands',
    messages: [{ key: transactionId, value: JSON.stringify(event) }]
    });

    res.json({ status: 'ok', transactionId });
});

app.listen(3000, () => console.log('API running on port 3000'));
