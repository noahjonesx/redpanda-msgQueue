/**
 * Redpanda/Kafka client config.
 * Uses env vars so you can point at any Kafka API (e.g. Redpanda at localhost:19092).
 */
const brokers = (process.env.KAFKA_BROKERS || "localhost:19092").split(",").map((b) => b.trim());

/** Optional SASL (e.g. for Redpanda quickstart with superuser). Leave unset for no auth. */
const sasl =
  process.env.KAFKA_SASL_USERNAME && process.env.KAFKA_SASL_PASSWORD
    ? {
        mechanism: process.env.KAFKA_SASL_MECHANISM || "plain",
        username: process.env.KAFKA_SASL_USERNAME,
        password: process.env.KAFKA_SASL_PASSWORD,
      }
    : undefined;

export const kafkaConfig = {
  clientId: "redpanda-app",
  brokers,
  sasl,
  ssl: !!process.env.KAFKA_SSL,
};

export const topic = process.env.KAFKA_TOPIC || "greetings";
