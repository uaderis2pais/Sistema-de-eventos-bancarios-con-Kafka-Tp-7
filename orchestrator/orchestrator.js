import { Kafka } from 'kafkajs';
import { v4 as uuidv4 } from 'uuid';

const kafka = new Kafka({
    clientId: 'orchestrator-service',
    brokers: [process.env.KAFKA_BROKER || 'localhost:9092'],
});

const consumer = kafka.consumer({ groupId: 'txn-command-group' });
const producer = kafka.producer();

await consumer.connect();
await producer.connect();
await consumer.subscribe({ topic: 'txn.commands', fromBeginning: false });

console.log('Orchestrator escuchando txn.commands...');

function buildEventEnvelope(type, userId, transactionId, payload, correlationId = null) {
    return {
    id: uuidv4(),
    type: `txn.${type}`,
    version: 1,
    ts: Date.now(),
    transactionId,
    userId,
    payload,
    correlationId,
    };
}

consumer.run({
    eachMessage: async ({ message }) => {
    const command = JSON.parse(message.value.toString());
    const { transactionId, userId } = command;

    console.log(`📥 Recibido comando: ${command.type} (${transactionId})`);

    try {
      // Paso 1: Reservar fondos
        const funds = buildEventEnvelope('FundsReserved', userId, transactionId, {
        ok: true,
        holdId: 'HOLD-' + transactionId.slice(0, 4),
        amount: command.amount,
        currency: command.currency,
        });
        await producer.send({ topic: 'txn.events', messages: [{ key: transactionId, value: JSON.stringify(funds) }] });
        console.log(`Emitido evento: ${funds.type}`);

      // Paso 2: Control antifraude
        const risk = Math.random() < 0.25 ? 'HIGH' : 'LOW';
        const fraud = buildEventEnvelope('FraudChecked', userId, transactionId, { risk });
        await producer.send({ topic: 'txn.events', messages: [{ key: transactionId, value: JSON.stringify(fraud) }] });
        console.log(`Emitido evento: ${fraud.type} (${risk})`);

      // Paso 3: Decisión según riesgo
        let finalEvent;
        if (risk === 'HIGH') {
        finalEvent = buildEventEnvelope('Reversed', userId, transactionId, { reason: 'Fraude detectado' });
        } else {
        finalEvent = buildEventEnvelope('Committed', userId, transactionId, { ledgerTxId: 'LED-' + transactionId.slice(0, 4) });
        }

        await producer.send({ topic: 'txn.events', messages: [{ key: transactionId, value: JSON.stringify(finalEvent) }] });
        console.log(`Emitido evento: ${finalEvent.type}`);

      // Paso 4: Notificación final
        const notified = buildEventEnvelope('Notified', userId, transactionId, {
        channels: ['email', 'push'],
        });
        await producer.send({ topic: 'txn.events', messages: [{ key: transactionId, value: JSON.stringify(notified) }] });
        console.log(`Emitido evento: ${notified.type}`);

        console.log(`Transacción ${transactionId} completada (${finalEvent.type})`);
    } catch (err) {
        console.error('Error procesando transacción:', err);
        const dlqEvent = buildEventEnvelope('DLQ', userId, transactionId, { error: err.message });
        await producer.send({ topic: 'txn.dlq', messages: [{ key: transactionId, value: JSON.stringify(dlqEvent) }] });
    }
    },
});
