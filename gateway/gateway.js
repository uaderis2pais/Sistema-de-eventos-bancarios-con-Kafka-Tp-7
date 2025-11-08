import { Kafka } from 'kafkajs';
import { WebSocketServer } from 'ws';

const kafka = new Kafka({
    clientId: 'gateway-service',
    brokers: [process.env.KAFKA_BROKER || 'host.docker.internal:9092'] // igual que en el orchestrator
});

const consumer = kafka.consumer({ groupId: 'txn-events-group' });
await consumer.connect();
await consumer.subscribe({ topic: 'txn.events', fromBeginning: true });

const wss = new WebSocketServer({ port: 4000 });
const clients = new Map(); // guarda clientes por userId o transactionId

console.log('Gateway WS corriendo en ws://localhost:4000');
console.log('Escuchando eventos de Kafka (txn.events)...');

// Escuchar los mensajes de Kafka
// Escuchar los mensajes de Kafka
consumer.run({
    eachMessage: async ({ message }) => {
    const event = JSON.parse(message.value.toString());
    const { transactionId, userId, type } = event;

    console.log(`📡 Nuevo evento recibido: ${type} (${transactionId})`);

    // Enviar solo al cliente correspondiente
    for (const [registeredUserId, ws] of clients.entries()) {
        if (registeredUserId === userId && ws.readyState === ws.OPEN) {
        ws.send(JSON.stringify(event));
        console.log(`🔁 Evento enviado a ${registeredUserId}`);
        }
    }
    },
});


// Manejar conexiones WebSocket
wss.on('connection', (ws) => {
    console.log('Cliente conectado');

    ws.on('message', (msg) => {
    try {
        const data = JSON.parse(msg);
        if (data.userId) {
        clients.set(data.userId, ws);
        console.log(`Cliente registrado: ${data.userId}`);
        }
    } catch {
        console.log('Mensaje WS inválido');
    }
    });

    ws.on('close', () => {
    for (const [id, socket] of clients.entries()) {
        if (socket === ws) clients.delete(id);
    }
    console.log('Cliente desconectado');
    });
});
