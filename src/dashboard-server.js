/**
 * Local dashboard server: lists topics and shows recent messages (Aspire-style).
 * Run: npm run dashboard  →  http://localhost:3000
 */
import express from "express";
import { Kafka } from "kafkajs";
import { kafkaConfig, topic as defaultTopic } from "./config.js";
import { fileURLToPath } from "url";
import { dirname, join } from "path";

const __dirname = dirname(fileURLToPath(import.meta.url));
const app = express();
const PORT = process.env.DASHBOARD_PORT || 3000;
const MAX_MESSAGES_PER_TOPIC = 200;

const kafka = new Kafka({ ...kafkaConfig, clientId: "redpanda-dashboard" });
const admin = kafka.admin();
const consumer = kafka.consumer({ groupId: "redpanda-dashboard-group" });

/** @type {Map<string, Array<{ partition: number; offset: string; timestamp: string; value: unknown }>>} */
const messagesByTopic = new Map();

function ensureTopicBuffer(topicName) {
  if (!messagesByTopic.has(topicName)) {
    messagesByTopic.set(topicName, []);
  }
  const buf = messagesByTopic.get(topicName);
  while (buf.length > MAX_MESSAGES_PER_TOPIC) buf.shift();
  return buf;
}

async function listTopics() {
  const topics = await admin.listTopics();
  return topics.filter((t) => !t.startsWith("__")); // hide internal
}

let subscribedTopics = new Set();

async function startConsumer() {
  await consumer.connect();
  let topics = await listTopics();
  if (topics.length === 0) topics = [defaultTopic];
  subscribedTopics = new Set(topics);
  await consumer.subscribe({ topics, fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ topic: topicName, partition, message }) => {
      const buf = ensureTopicBuffer(topicName);
      const valueRaw = message.value?.toString() ?? "";
      let value = valueRaw;
      try {
        value = JSON.parse(valueRaw);
      } catch {
        // keep as string
      }
      buf.push({
        partition,
        offset: message.offset,
        timestamp: message.timestamp || Date.now(),
        value,
      });
    },
  });

  // Refresh subscription when new topics appear
  setInterval(async () => {
    try {
      const current = await listTopics();
      const next = current.length ? current : [defaultTopic];
      const nextSet = new Set(next);
      if (nextSet.size !== subscribedTopics.size || next.some((t) => !subscribedTopics.has(t))) {
        subscribedTopics = nextSet;
        await consumer.subscribe({ topics: next, fromBeginning: false });
      }
    } catch {
      // ignore
    }
  }, 15000);
}

app.use(express.static(join(__dirname, "..", "public")));

app.get("/api/topics", async (_req, res) => {
  try {
    const topics = await listTopics();
    res.json({ topics: topics.sort() });
  } catch (e) {
    res.status(500).json({ error: String(e.message) });
  }
});

app.get("/api/topics/:topic/messages", (req, res) => {
  const { topic } = req.params;
  const limit = Math.min(Number(req.query.limit) || 100, MAX_MESSAGES_PER_TOPIC);
  const buf = messagesByTopic.get(topic) || [];
  const messages = buf.slice(-limit).reverse();
  res.json({ topic, messages });
});

app.get("/api/health", (_req, res) => {
  res.json({ ok: true });
});

async function main() {
  await admin.connect();
  await startConsumer();

  app.listen(PORT, () => {
    console.log(`Dashboard: http://localhost:${PORT}`);
  });
}

main().catch((e) => {
  console.error("Dashboard error:", e);
  process.exit(1);
});
