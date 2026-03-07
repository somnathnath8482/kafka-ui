require("dotenv").config();

const express = require("express");
const cors = require("cors");
const { Kafka, logLevel } = require("kafkajs");

const app = express();
const port = Number(process.env.PORT || 4000);
const internalTopicPrefix = "__";

app.use(cors());
app.use(express.json({ limit: "1mb" }));

const brokers = String(process.env.KAFKA_BROKERS || "****.cloud:9092")
  .split(",")
  .map((entry) => entry.trim())
  .filter(Boolean);

const kafka = new Kafka({
  clientId: process.env.KAFKA_CLIENT_ID || "kafka-ui",
  brokers,
  logLevel: logLevel.NOTHING,
});

const admin = kafka.admin();
const producer = kafka.producer();

let adminConnected = false;
let producerConnected = false;

function toInt(value, fallback = 0) {
  const parsed = Number(value);
  return Number.isFinite(parsed) ? Math.trunc(parsed) : fallback;
}

function clamp(value, min, max) {
  return Math.min(Math.max(value, min), max);
}

function toText(value) {
  if (value === null || value === undefined) {
    return null;
  }
  if (Buffer.isBuffer(value)) {
    return value.toString("utf8");
  }
  return String(value);
}

function formatHeaders(headers = {}) {
  const entries = Object.entries(headers);
  if (!entries.length) {
    return {};
  }
  return entries.reduce((acc, [key, value]) => {
    acc[key] = toText(value);
    return acc;
  }, {});
}

function isVisibleTopic(topicName) {
  return topicName && !topicName.startsWith(internalTopicPrefix);
}

async function ensureAdmin() {
  if (!adminConnected) {
    await admin.connect();
    adminConnected = true;
  }
}

async function ensureProducer() {
  if (!producerConnected) {
    await producer.connect();
    producerConnected = true;
  }
}

async function getTopicMetadata(topicName) {
  await ensureAdmin();
  if (!topicName) {
    return admin.fetchTopicMetadata();
  }

  try {
    return await admin.fetchTopicMetadata({ topics: [topicName] });
  } catch (error) {
    const fullMetadata = await admin.fetchTopicMetadata();
    return {
      ...fullMetadata,
      topics: fullMetadata.topics.filter((topic) => topic.name === topicName),
    };
  }
}

async function getVisibleTopics() {
  const metadata = await getTopicMetadata();
  return metadata.topics
    .filter((topic) => isVisibleTopic(topic.name))
    .sort((a, b) => a.name.localeCompare(b.name));
}

function summarizeTopic(topic) {
  const replicationFactor = topic.partitions.length
    ? Math.max(...topic.partitions.map((partition) => partition.replicas.length))
    : 0;

  return {
    name: topic.name,
    partitionCount: topic.partitions.length,
    replicationFactor,
  };
}

function formatMessageRecord(partition, message) {
  const timestampAsNumber = toInt(message.timestamp, NaN);
  const timestamp = Number.isFinite(timestampAsNumber) && timestampAsNumber > 0
    ? new Date(timestampAsNumber).toISOString()
    : null;
  const keyBytes = Buffer.isBuffer(message.key) ? message.key.length : 0;
  const valueBytes = Buffer.isBuffer(message.value) ? message.value.length : 0;
  const headersCount = Object.keys(message.headers || {}).length;

  return {
    partition,
    offset: toInt(message.offset, -1),
    key: toText(message.key),
    value: toText(message.value),
    timestamp,
    headers: formatHeaders(message.headers),
    keyBytes,
    valueBytes,
    totalBytes: keyBytes + valueBytes,
    headersCount,
  };
}

async function collectMessages({
  topic,
  partition,
  startOffset,
  limit,
  timeoutMs = 5000,
}) {
  const groupId = `kafka-ui-browser-${Date.now()}-${Math.floor(Math.random() * 100000)}`;
  const consumer = kafka.consumer({ groupId, allowAutoTopicCreation: false });
  const records = [];
  let seeked = false;
  let finished = false;
  let resolveDone;
  let rejectDone;
  let timeoutRef;

  const done = new Promise((resolve, reject) => {
    resolveDone = resolve;
    rejectDone = reject;
  });

  const finish = (error) => {
    if (finished) {
      return;
    }
    finished = true;
    if (error) {
      rejectDone(error);
      return;
    }
    resolveDone();
  };

  try {
    await consumer.connect();
    await consumer.subscribe({ topic, fromBeginning: true });

    consumer.on(consumer.events.GROUP_JOIN, async () => {
      if (seeked) {
        return;
      }
      seeked = true;
      await consumer.seek({ topic, partition, offset: String(startOffset) });
    });

    const runPromise = consumer.run({
      autoCommit: false,
      eachMessage: async ({ partition: currentPartition, message }) => {
        if (currentPartition !== partition) {
          return;
        }

        const currentOffset = toInt(message.offset, -1);
        if (currentOffset < startOffset) {
          return;
        }

        records.push(formatMessageRecord(partition, message));
        if (records.length >= limit) {
          finish();
        }
      },
    }).catch((error) => {
      finish(error);
    });

    timeoutRef = setTimeout(() => finish(), timeoutMs);

    await done;
    clearTimeout(timeoutRef);
    await consumer.stop();
    await runPromise;
  } finally {
    clearTimeout(timeoutRef);
    await consumer.disconnect().catch(() => undefined);
  }

  return records.sort((a, b) => a.offset - b.offset);
}

async function getCommittedOffsetsByGroup(groupId, topics) {
  const offsets = [];
  for (const topic of topics) {
    try {
      const partitions = await admin.fetchOffsets({ groupId, topic });
      if (partitions.some((entry) => toInt(entry.offset, -1) >= 0)) {
        offsets.push({ topic, partitions });
      }
    } catch (error) {
      continue;
    }
  }
  return offsets;
}

async function buildGroupLagDetails(groupId, topics) {
  const committedByTopic = await getCommittedOffsetsByGroup(groupId, topics);
  const lagDetails = [];

  for (const topicOffsets of committedByTopic) {
    const logEndOffsets = await admin.fetchTopicOffsets(topicOffsets.topic).catch(() => []);
    const logEndByPartition = new Map(
      logEndOffsets.map((entry) => [entry.partition, entry])
    );

    for (const committedPartition of topicOffsets.partitions) {
      const partitionId = toInt(committedPartition.partition, -1);
      const committedOffset = toInt(committedPartition.offset, -1);
      const partitionLogEnd = logEndByPartition.get(partitionId);
      const highOffset = toInt(
        partitionLogEnd?.high ?? partitionLogEnd?.offset,
        0
      );
      const lag = committedOffset >= 0 ? Math.max(highOffset - committedOffset, 0) : null;

      lagDetails.push({
        topic: topicOffsets.topic,
        partition: partitionId,
        committedOffset,
        highOffset,
        lag,
      });
    }
  }

  return lagDetails.sort((a, b) => {
    const topicComparison = a.topic.localeCompare(b.topic);
    return topicComparison !== 0 ? topicComparison : a.partition - b.partition;
  });
}

app.get("/brokers", async (req, res, next) => {
  try {
    await ensureAdmin();

    const [clusterInfo, topics] = await Promise.all([
      admin.describeCluster().catch(() => null),
      getVisibleTopics(),
    ]);

    const partitionCount = topics.reduce(
      (sum, topic) => sum + topic.partitions.length,
      0
    );

    res.json({
      brokers: clusterInfo?.brokers || [],
      brokerCount: clusterInfo?.brokers?.length || 0,
      topicCount: topics.length,
      partitionCount,
      clusterId: clusterInfo?.clusterId || null,
      controller: clusterInfo?.controller || null,
      metadataTimestamp: new Date().toISOString(),
    });
  } catch (error) {
    next(error);
  }
});

app.get("/topics", async (req, res, next) => {
  try {
    const topics = await getVisibleTopics();
    res.json({
      count: topics.length,
      topics: topics.map(summarizeTopic),
    });
  } catch (error) {
    next(error);
  }
});

app.post("/topics", async (req, res, next) => {
  try {
    await ensureAdmin();

    const { name, numPartitions, replicationFactor } = req.body || {};
    const topicName = typeof name === "string" ? name.trim() : "";
    const partitions = toInt(numPartitions, 1);
    const replicas = toInt(replicationFactor, 1);

    if (!topicName) {
      res.status(400).json({ error: "'name' is required" });
      return;
    }

    if (partitions < 1) {
      res.status(400).json({ error: "'numPartitions' must be >= 1" });
      return;
    }

    if (replicas < 1) {
      res.status(400).json({ error: "'replicationFactor' must be >= 1" });
      return;
    }

    const created = await admin.createTopics({
      waitForLeaders: true,
      topics: [
        {
          topic: topicName,
          numPartitions: partitions,
          replicationFactor: replicas,
        },
      ],
    });

    if (!created) {
      res.status(409).json({
        error: `Topic '${topicName}' already exists or was not created`,
      });
      return;
    }

    res.status(201).json({
      status: "ok",
      topic: topicName,
      numPartitions: partitions,
      replicationFactor: replicas,
    });
  } catch (error) {
    next(error);
  }
});

app.delete("/topics/:name", async (req, res, next) => {
  try {
    await ensureAdmin();
    const topicName = (req.params.name || "").trim();

    if (!topicName) {
      res.status(400).json({ error: "Topic name is required" });
      return;
    }

    await admin.deleteTopics({
      topics: [topicName],
      timeout: 30000,
    });

    res.json({
      status: "ok",
      deletedTopic: topicName,
    });
  } catch (error) {
    next(error);
  }
});

app.get("/topics/:name", async (req, res, next) => {
  try {
    const topicName = req.params.name;
    const metadata = await getTopicMetadata(topicName);
    const topic = metadata.topics.find((entry) => entry.name === topicName);

    if (!topic) {
      res.status(404).json({ error: `Topic '${topicName}' not found` });
      return;
    }

    const offsets = await admin.fetchTopicOffsets(topicName).catch(() => []);
    const offsetByPartition = new Map(
      offsets.map((entry) => [entry.partition, entry])
    );

    const topicSummary = summarizeTopic(topic);
    const partitions = topic.partitions
      .map((partition) => {
        const offsetInfo = offsetByPartition.get(partition.partitionId);
        return {
          partitionId: partition.partitionId,
          leader: partition.leader,
          replicas: partition.replicas,
          isr: partition.isr,
          lowOffset: toInt(offsetInfo?.low, 0),
          highOffset: toInt(offsetInfo?.high ?? offsetInfo?.offset, 0),
        };
      })
      .sort((a, b) => a.partitionId - b.partitionId);

    res.json({
      ...topicSummary,
      partitions,
    });
  } catch (error) {
    next(error);
  }
});

app.get("/topics/:name/messages", async (req, res, next) => {
  try {
    const topicName = req.params.name;
    const partition = Math.max(toInt(req.query.partition, 0), 0);
    const requestedLimit = toInt(req.query.limit, 50);
    const limit = clamp(requestedLimit, 1, 500);
    const from = String(req.query.from || "latest");

    const topicOffsets = await admin.fetchTopicOffsets(topicName);
    const partitionOffsets = topicOffsets.find(
      (entry) => entry.partition === partition
    );

    if (!partitionOffsets) {
      res.status(404).json({
        error: `Partition ${partition} was not found in topic '${topicName}'`,
      });
      return;
    }

    const lowOffset = toInt(partitionOffsets.low, 0);
    const highOffset = toInt(partitionOffsets.high ?? partitionOffsets.offset, 0);

    let startOffset = lowOffset;
    if (from === "latest") {
      startOffset = Math.max(lowOffset, highOffset - limit);
    } else if (from === "offset") {
      const desiredOffset = toInt(req.query.offset, lowOffset);
      startOffset = clamp(desiredOffset, lowOffset, highOffset);
    }

    const messages = startOffset >= highOffset
      ? []
      : await collectMessages({
        topic: topicName,
        partition,
        startOffset,
        limit,
      });

    const firstOffset = messages.length ? messages[0].offset : startOffset;
    const lastOffset = messages.length
      ? messages[messages.length - 1].offset
      : startOffset;

    res.json({
      topic: topicName,
      partition,
      from,
      requestedOffset: startOffset,
      lowOffset,
      highOffset,
      limit,
      count: messages.length,
      nextOffset: lastOffset + 1,
      hasOlder: firstOffset > lowOffset,
      hasNewer: lastOffset + 1 < highOffset,
      messages,
    });
  } catch (error) {
    next(error);
  }
});

app.post("/produce", async (req, res, next) => {
  try {
    const { topic, key, value, partition, headers } = req.body;

    if (!topic) {
      res.status(400).json({ error: "'topic' is required" });
      return;
    }

    if (value === undefined || value === null) {
      res.status(400).json({ error: "'value' is required" });
      return;
    }

    await ensureProducer();

    const message = {
      key: key !== undefined && key !== null ? String(key) : undefined,
      value: typeof value === "string" ? value : JSON.stringify(value),
      partition: Number.isInteger(partition) ? partition : undefined,
      headers: headers && typeof headers === "object" ? headers : undefined,
    };

    const result = await producer.send({
      topic,
      messages: [message],
      acks: -1,
    });

    res.json({
      status: "ok",
      topic,
      partition: result[0]?.partition,
      baseOffset: result[0]?.baseOffset,
      logAppendTime: result[0]?.logAppendTime || null,
    });
  } catch (error) {
    next(error);
  }
});

app.post("/topics/:name/tombstone", async (req, res, next) => {
  try {
    const topic = (req.params.name || "").trim();
    const { key, partition, headers } = req.body || {};

    if (!topic) {
      res.status(400).json({ error: "Topic name is required" });
      return;
    }

    if (key === undefined || key === null || String(key).trim() === "") {
      res.status(400).json({ error: "'key' is required for tombstone messages" });
      return;
    }

    await ensureProducer();

    const result = await producer.send({
      topic,
      messages: [
        {
          key: String(key),
          value: null,
          partition: Number.isInteger(partition) ? partition : undefined,
          headers: headers && typeof headers === "object" ? headers : undefined,
        },
      ],
      acks: -1,
    });

    res.json({
      status: "ok",
      topic,
      partition: result[0]?.partition,
      baseOffset: result[0]?.baseOffset,
      note: "Tombstone written. Actual deletion depends on topic compaction policy.",
    });
  } catch (error) {
    next(error);
  }
});

app.get("/consumer-groups", async (req, res, next) => {
  try {
    await ensureAdmin();

    const [groupsResponse, metadata] = await Promise.all([
      admin.listGroups(),
      getTopicMetadata(),
    ]);

    const visibleTopicNames = metadata.topics
      .map((topic) => topic.name)
      .filter(isVisibleTopic);

    const groups = groupsResponse.groups || [];
    const groupIds = groups.map((group) => group.groupId);
    const descriptionResponse = groupIds.length
      ? await admin.describeGroups(groupIds)
      : { groups: [] };
    const descriptions = descriptionResponse.groups || descriptionResponse || [];
    const descriptionById = new Map(
      descriptions.map((description) => [description.groupId, description])
    );

    const detailedGroups = await Promise.all(
      groups.map(async (group) => {
        const description = descriptionById.get(group.groupId) || {};
        const offsets = await buildGroupLagDetails(group.groupId, visibleTopicNames);
        const totalLag = offsets.reduce(
          (sum, item) => sum + (typeof item.lag === "number" ? item.lag : 0),
          0
        );

        const members = (description.members || []).map((member) => ({
          memberId: member.memberId,
          clientId: member.clientId || null,
          clientHost: member.clientHost || null,
        }));

        return {
          groupId: group.groupId,
          protocolType: group.protocolType || null,
          state: description.state || null,
          members,
          memberCount: members.length,
          totalLag,
          offsets,
        };
      })
    );

    res.json({
      count: detailedGroups.length,
      groups: detailedGroups.sort((a, b) => a.groupId.localeCompare(b.groupId)),
    });
  } catch (error) {
    next(error);
  }
});

app.get("/health", (req, res) => {
  res.json({
    status: "ok",
    brokers,
    timestamp: new Date().toISOString(),
  });
});

app.use((error, req, res, next) => {
  console.error("[kafka-ui] API error:", error);
  res.status(500).json({
    error: "Internal server error",
    details: error.message || String(error),
  });
});

async function shutdown() {
  await Promise.all([
    admin.disconnect().catch(() => undefined),
    producer.disconnect().catch(() => undefined),
  ]);
  process.exit(0);
}

process.on("SIGINT", shutdown);
process.on("SIGTERM", shutdown);

app.listen(port, () => {
  console.log(`[kafka-ui] backend running on http://localhost:${port}`);
  console.log(`[kafka-ui] brokers: ${brokers.join(", ")}`);
});
