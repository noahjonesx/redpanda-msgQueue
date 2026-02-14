import { Kafka } from "kafkajs";
import { kafkaConfig, topic } from "./config.js";

const kafka = new Kafka(kafkaConfig);
const consumer = kafka.consumer({ groupId: "redpanda-app-group" });

async function run() {
  await consumer.connect();
  await consumer.subscribe({ topic, fromBeginning: true });

  const ts = () => new Date().toISOString();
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

  console.log(`[${ts()}] Consuming from topic "${topic}". Ctrl+C to stop.`);
}

run().catch((e) => {
  console.error("Consumer error:", e);
  process.exit(1);
});
