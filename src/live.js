/**
 * Single-terminal view: produces every 3s and consumes in the same process.
 * Run: npm run live
 */
import { Kafka } from "kafkajs";
import { kafkaConfig, topic } from "./config.js";

const kafka = new Kafka(kafkaConfig);
const producer = kafka.producer();
const consumer = kafka.consumer({ groupId: "redpanda-app-live" });

const ts = () => new Date().toISOString();

async function run() {
  await producer.connect();
  await consumer.connect();
  await consumer.subscribe({ topic, fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ partition, message }) => {
      const value = message.value?.toString() ?? "";
      let parsed = value;
      try {
        parsed = JSON.parse(value);
      } catch {
        // keep as string
      }
      console.log(`[${ts()}] [CONSUMED] p${partition} ${typeof parsed === "string" ? parsed : JSON.stringify(parsed)}`);
    },
  });

  const sendOne = async () => {
    const payload = { msg: "Live message", at: ts() };
    await producer.send({ topic, messages: [{ value: JSON.stringify(payload) }] });
    console.log(`[${ts()}] [PRODUCED]  ${JSON.stringify(payload)}`);
  };

  console.log(`[${ts()}] Live mode → topic "${topic}". Producing every 3s. Ctrl+C to stop.\n`);
  await sendOne();
  const interval = setInterval(sendOne, 3000);

  process.on("SIGINT", async () => {
    clearInterval(interval);
    await producer.disconnect();
    await consumer.disconnect();
    process.exit(0);
  });
}

run().catch((e) => {
  console.error("Live error:", e);
  process.exit(1);
});
