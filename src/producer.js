import { Kafka } from "kafkajs";
import { kafkaConfig, topic } from "./config.js";

const kafka = new Kafka(kafkaConfig);
const producer = kafka.producer();

const watch = process.argv.includes("--watch");
const ts = () => new Date().toISOString();

function logProduced(value) {
  console.log(`[${ts()}] [PRODUCED] ${typeof value === "string" ? value : JSON.stringify(value)}`);
}

async function sendOne() {
  const payload = { msg: "Hello Noah, I'm your new Redpanda!", at: ts() };
  const value = JSON.stringify(payload);
  await producer.send({ topic, messages: [{ value }] });
  logProduced(payload);
}

async function runOnce() {
  await producer.connect();
  const messages = [
    { value: JSON.stringify({ msg: "TESTING testing from Redpanda!", at: ts() }) },
    { value: JSON.stringify({ msg: "Second message", at: ts() }) },
    { value: "Plain text message" },
  ];
  await producer.send({ topic, messages });
  messages.forEach((m) => {
    try {
      logProduced(JSON.parse(m.value));
    } catch {
      logProduced(m.value);
    }
  });
  console.log(`[${ts()}] Produced ${messages.length} message(s) to topic "${topic}".`);
  await producer.disconnect();
}

async function runWatch() {
  await producer.connect();
  console.log(`[${ts()}] Producer watch mode → topic "${topic}". Ctrl+C to stop.`);
  await sendOne();
  const interval = setInterval(sendOne, 3000);
  process.on("SIGINT", async () => {
    clearInterval(interval);
    await producer.disconnect();
    process.exit(0);
  });
}

async function run() {
  if (watch) await runWatch();
  else await runOnce();
}

run().catch((e) => {
  console.error("Producer error:", e);
  process.exit(1);
});
