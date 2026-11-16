import { createClient } from 'redis';
import * as dotenv from 'dotenv';
import mqtt from 'mqtt';
import axios from 'axios';

dotenv.config();

const REDIS_URL = process.env.REDIS_URL || 'redis://localhost:6379';
const MQTT_BROKER = process.env.MQTT_BROKER || 'mqtt://localhost:1883';
const ACTION_TRANSPORT = (process.env.ACTION_TRANSPORT || 'pubsub').toLowerCase();
const ACTION_CHANNEL = process.env.ACTION_CHANNEL || 'orchestreca_actions';
const ACTION_STREAM = process.env.ACTION_STREAM || 'orchestreca_actions_stream';
const ACTION_GROUP = process.env.ACTION_CONSUMER_GROUP || 'orchestreca_executor';
const ACTION_CONSUMER = process.env.ACTION_CONSUMER_NAME || 'executor-1';
const ACTION_STREAM_START_ID = process.env.ACTION_STREAM_START_ID || '$';
const ACTION_BATCH = Math.max(1, parseInt(process.env.ACTION_BATCH || '16', 10));
const ACTION_BLOCK_MS = Math.max(1, parseInt(process.env.ACTION_BLOCK_MS || '1000', 10));

// Connect to MQTT Broker for device commands
const mqttClient = mqtt.connect(MQTT_BROKER);
mqttClient.on('connect', () => {
    console.log(`Connected to MQTT Broker at ${MQTT_BROKER}`);
});
mqttClient.on('error', (err) => {
    console.error(`MQTT Error:`, err);
});

async function handleAction(action: any): Promise<void> {
    console.log(`\n[+] Received Action Command:`, action.action_type || action.type);
    console.log(`    Target: ${action.target}`);
    console.log(`    Parameters:`, action.parameters || action.payload);
    await executeDeviceAction(action);
}

async function ensureGroup(client: ReturnType<typeof createClient>): Promise<void> {
    try {
        await client.xGroupCreate(ACTION_STREAM, ACTION_GROUP, ACTION_STREAM_START_ID, {
            MKSTREAM: true,
        });
        console.log(`Created consumer group ${ACTION_GROUP} on ${ACTION_STREAM}`);
    } catch (error: any) {
        if (!String(error?.message || error).includes('BUSYGROUP')) {
            throw error;
        }
    }
}

async function runStreamConsumer(client: ReturnType<typeof createClient>): Promise<void> {
    await ensureGroup(client);
    console.log(
        `Consuming actions from stream ${ACTION_STREAM} via group ${ACTION_GROUP} as ${ACTION_CONSUMER}`,
    );

    // Deliver entries that were read before a disconnect but never acknowledged.
    let pending = true;
    while (true) {
        try {
            if (pending) {
                while (true) {
                    const drained: any = await client.xReadGroup(
                        ACTION_GROUP,
                        ACTION_CONSUMER,
                        [{ key: ACTION_STREAM, id: '0' }],
                        { COUNT: ACTION_BATCH },
                    );
                    const messages = drained?.[0]?.messages ?? [];
                    if (messages.length === 0) break;
                    for (const message of messages) {
                        await processStreamEntry(client, message);
                    }
                    if (messages.length < ACTION_BATCH) break;
                }
                pending = false;
            }

            const response: any = await client.xReadGroup(
                ACTION_GROUP,
                ACTION_CONSUMER,
                [{ key: ACTION_STREAM, id: '>' }],
                { COUNT: ACTION_BATCH, BLOCK: ACTION_BLOCK_MS },
            );
            const messages = response?.[0]?.messages ?? [];
            for (const message of messages) {
                await processStreamEntry(client, message);
            }
        } catch (error) {
            console.error('Action stream consumer error:', error);
            pending = true;
            await new Promise((resolve) => setTimeout(resolve, 1000));
            try {
                await ensureGroup(client);
            } catch (reconnectError) {
                console.error('Stream re-subscribe failed:', reconnectError);
            }
        }
    }
}

async function processStreamEntry(
    client: ReturnType<typeof createClient>,
    message: { id: string; message: Record<string, string> },
): Promise<void> {
    const raw = message.message.action;
    if (!raw) {
        console.error(`Stream entry ${message.id} has no action field; acknowledging`);
        await client.xAck(ACTION_STREAM, ACTION_GROUP, message.id);
        return;
    }
    try {
        await handleAction(JSON.parse(raw));
        await client.xAck(ACTION_STREAM, ACTION_GROUP, message.id);
    } catch (error) {
        // Leave the entry pending so a retry can happen after reconnect.
        console.error(`Failed to process stream entry ${message.id}:`, error);
    }
}

async function main() {
    console.log(`Starting OrchestrECA TypeScript Action Executor...`);

    const subscriber = createClient({ url: REDIS_URL });

    subscriber.on('error', (err) => console.log('Redis Client Error', err));

    await subscriber.connect();
    console.log(`Connected to Redis at ${REDIS_URL}`);

    if (ACTION_TRANSPORT === 'stream') {
        await runStreamConsumer(subscriber);
        return;
    }

    await subscriber.subscribe(ACTION_CHANNEL, async (message) => {
        try {
            await handleAction(JSON.parse(message));
        } catch (error) {
            console.error(`[-] Failed to process action:`, error);
        }
    });

    console.log(`Listening for actions on channel: ${ACTION_CHANNEL}`);
}

async function executeDeviceAction(action: any) {
    return new Promise<void>(async (resolve, reject) => {
        try {
            const type = action.action_type || action.type;
            const params = action.parameters || action.params || action.payload || {};
            const target = action.target;

            if (type === 'device_command') {
                const topic = `smart_building/commands/${target}`;
                console.log(`    [MQTT] Publishing to ${topic} with payload:`, params);
                mqttClient.publish(topic, JSON.stringify(params), (err) => {
                    if (err) {
                        console.error(`    [MQTT] Failed to publish:`, err);
                        return reject(err);
                    }
                    console.log(`    [Status] Success. Hardware acknowledged via MQTT.`);
                    resolve();
                });
            } else if (type === 'webhook') {
                console.log(`    [Webhook] Sending POST to ${target} with payload:`, params);
                const response = await axios.post(target, params, { timeout: action.timeout || 5000 });
                console.log(`    [Status] Webhook Success. Status: ${response.status}`);
                resolve();
            } else {
                console.log(`    [Simulated] Executing ${type} on ${target}`);
                setTimeout(() => resolve(), 500);
            }
        } catch (error) {
            console.error(`    [Error] Action execution failed:`, error);
            reject(error);
        }
    });
}

// Handle shutdown
process.on('SIGINT', () => {
    console.log('\nShutting down Action Executor...');
    process.exit(0);
});

main().catch(console.error);
