import React, { useCallback, useEffect, useMemo, useState } from "react";
import "./App.css";
import {
  createTopic,
  deleteTopic,
  fetchClusterOverview,
  fetchConsumerGroups,
  fetchTopicDetails,
  fetchTopicMessages,
  fetchTopics,
  produceMessage,
  sendTombstone,
} from "./api";
import {
  ClusterOverview,
  ConsumerGroup,
  KafkaMessage,
  MessageResponse,
  TopicDetails,
  TopicSummary,
} from "./types";

type Tab = "topic" | "messages" | "produce" | "groups";

const initialJson = `{
  "event": "debug-test",
  "source": "kafka-ui"
}`;

function toErrorMessage(error: unknown): string {
  if (error instanceof Error) {
    return error.message;
  }
  return String(error);
}

function prettyJson(value: string | null): string {
  if (value === null) {
    return "null";
  }

  try {
    return JSON.stringify(JSON.parse(value), null, 2);
  } catch (error) {
    return value;
  }
}

function App() {
  const [cluster, setCluster] = useState<ClusterOverview | null>(null);
  const [topics, setTopics] = useState<TopicSummary[]>([]);
  const [topicDetails, setTopicDetails] = useState<TopicDetails | null>(null);
  const [consumerGroups, setConsumerGroups] = useState<ConsumerGroup[]>([]);

  const [selectedTopic, setSelectedTopic] = useState<string>("");
  const [activeTab, setActiveTab] = useState<Tab>("topic");
  const [topicFilter, setTopicFilter] = useState<string>("");
  const [expandedGroupId, setExpandedGroupId] = useState<string>("");

  const [partition, setPartition] = useState<number>(0);
  const [startFrom, setStartFrom] = useState<"latest" | "earliest" | "offset">("latest");
  const [customOffset, setCustomOffset] = useState<string>("0");
  const [messageLimit, setMessageLimit] = useState<number>(50);
  const [messageResponse, setMessageResponse] = useState<MessageResponse | null>(null);
  const [selectedMessage, setSelectedMessage] = useState<KafkaMessage | null>(null);

  const [produceKey, setProduceKey] = useState<string>("");
  const [producePartition, setProducePartition] = useState<string>("");
  const [producePayload, setProducePayload] = useState<string>(initialJson);
  const [newTopicName, setNewTopicName] = useState<string>("");
  const [newTopicPartitions, setNewTopicPartitions] = useState<string>("1");
  const [newTopicReplication, setNewTopicReplication] = useState<string>("1");

  const [loadingOverview, setLoadingOverview] = useState<boolean>(true);
  const [loadingTopics, setLoadingTopics] = useState<boolean>(true);
  const [loadingTopicDetails, setLoadingTopicDetails] = useState<boolean>(false);
  const [loadingMessages, setLoadingMessages] = useState<boolean>(false);
  const [loadingGroups, setLoadingGroups] = useState<boolean>(true);

  const [errorText, setErrorText] = useState<string>("");
  const [produceStatus, setProduceStatus] = useState<string>("");
  const [createTopicStatus, setCreateTopicStatus] = useState<string>("");
  const [topicDeleteStatus, setTopicDeleteStatus] = useState<string>("");
  const [tombstoneStatus, setTombstoneStatus] = useState<string>("");
  const [groupsLastUpdatedAt, setGroupsLastUpdatedAt] = useState<string>("");

  const filteredTopics = useMemo(() => {
    const term = topicFilter.trim().toLowerCase();
    if (!term) {
      return topics;
    }
    return topics.filter((topic) => topic.name.toLowerCase().includes(term));
  }, [topics, topicFilter]);

  const loadOverview = useCallback(async () => {
    setLoadingOverview(true);
    try {
      const overview = await fetchClusterOverview();
      setCluster(overview);
    } catch (error) {
      setErrorText(`Failed to load cluster overview: ${toErrorMessage(error)}`);
    } finally {
      setLoadingOverview(false);
    }
  }, []);

  const loadTopics = useCallback(async () => {
    setLoadingTopics(true);
    try {
      const topicList = await fetchTopics();
      setTopics(topicList);
      if (!selectedTopic && topicList.length > 0) {
        setSelectedTopic(topicList[0].name);
      }
    } catch (error) {
      setErrorText(`Failed to load topics: ${toErrorMessage(error)}`);
    } finally {
      setLoadingTopics(false);
    }
  }, [selectedTopic]);

  const loadConsumerGroups = useCallback(async () => {
    setLoadingGroups(true);
    try {
      const groups = await fetchConsumerGroups();
      setConsumerGroups(groups);
      setGroupsLastUpdatedAt(new Date().toISOString());
      if (!expandedGroupId && groups.length > 0) {
        setExpandedGroupId(groups[0].groupId);
      }
    } catch (error) {
      setErrorText(`Failed to load consumer groups: ${toErrorMessage(error)}`);
    } finally {
      setLoadingGroups(false);
    }
  }, [expandedGroupId]);

  const loadTopic = useCallback(async (topicName: string) => {
    if (!topicName) {
      setTopicDetails(null);
      return;
    }

    setLoadingTopicDetails(true);
    try {
      const details = await fetchTopicDetails(topicName);
      setTopicDetails(details);
      if (details.partitions.length > 0) {
        setPartition(details.partitions[0].partitionId);
      }
    } catch (error) {
      setErrorText(`Failed to load topic details: ${toErrorMessage(error)}`);
    } finally {
      setLoadingTopicDetails(false);
    }
  }, []);

  const loadMessages = useCallback(
    async (mode?: "latest" | "earliest" | "offset", offset?: number) => {
      if (!selectedTopic) {
        return;
      }

      const from = mode || startFrom;
      const parsedOffset = typeof offset === "number"
        ? offset
        : Number(customOffset);

      if (from === "offset" && !Number.isFinite(parsedOffset)) {
        setErrorText("Offset mode requires a valid numeric offset.");
        return;
      }

      setLoadingMessages(true);
      try {
        const response = await fetchTopicMessages({
          topic: selectedTopic,
          partition,
          from,
          offset: from === "offset" ? parsedOffset : undefined,
          limit: messageLimit,
        });

        setMessageResponse(response);
        setSelectedMessage(response.messages[0] || null);
        setErrorText("");
      } catch (error) {
        setErrorText(`Failed to load messages: ${toErrorMessage(error)}`);
      } finally {
        setLoadingMessages(false);
      }
    },
    [customOffset, messageLimit, partition, selectedTopic, startFrom]
  );

  useEffect(() => {
    void loadOverview();
    void loadTopics();
    void loadConsumerGroups();
  }, [loadConsumerGroups, loadOverview, loadTopics]);

  useEffect(() => {
    if (!selectedTopic && topics.length > 0) {
      setSelectedTopic(topics[0].name);
      return;
    }

    if (selectedTopic && !topics.some((topic) => topic.name === selectedTopic) && topics.length > 0) {
      setSelectedTopic(topics[0].name);
    }
  }, [selectedTopic, topics]);

  useEffect(() => {
    if (selectedTopic) {
      void loadTopic(selectedTopic);
      setMessageResponse(null);
      setSelectedMessage(null);
      setProduceStatus("");
      setErrorText("");
    }
  }, [loadTopic, selectedTopic]);

  const selectedMessagePayload = useMemo(
    () => prettyJson(selectedMessage?.value || null),
    [selectedMessage]
  );

  const onProduceSubmit = async (event: React.FormEvent<HTMLFormElement>) => {
    event.preventDefault();

    if (!selectedTopic) {
      return;
    }

    setProduceStatus("");
    try {
      const value = JSON.parse(producePayload);
      const partitionId = producePartition.trim() === "" ? undefined : Number(producePartition);

      const response = await produceMessage({
        topic: selectedTopic,
        key: produceKey.trim() || undefined,
        partition: Number.isFinite(partitionId) ? partitionId : undefined,
        value,
      });

      setProduceStatus(
        `Message published to partition ${response.partition} at offset ${response.baseOffset}.`
      );
      setErrorText("");
    } catch (error) {
      setProduceStatus("");
      setErrorText(`Failed to produce message: ${toErrorMessage(error)}`);
    }
  };

  const onCreateTopicSubmit = async (event: React.FormEvent<HTMLFormElement>) => {
    event.preventDefault();

    const topicName = newTopicName.trim();
    const partitions = Number(newTopicPartitions);
    const replicationFactor = Number(newTopicReplication);

    if (!topicName) {
      setErrorText("Topic name is required.");
      return;
    }

    if (!Number.isInteger(partitions) || partitions < 1) {
      setErrorText("Partitions must be an integer >= 1.");
      return;
    }

    if (!Number.isInteger(replicationFactor) || replicationFactor < 1) {
      setErrorText("Replication factor must be an integer >= 1.");
      return;
    }

    try {
      const response = await createTopic({
        name: topicName,
        numPartitions: partitions,
        replicationFactor,
      });

      setCreateTopicStatus(
        `Topic '${response.topic}' created (${response.numPartitions} partitions, rf ${response.replicationFactor}).`
      );
      setErrorText("");
      setNewTopicName("");
      setTopicDeleteStatus("");
      await loadTopics();
      await loadOverview();
      setSelectedTopic(response.topic);
      setActiveTab("topic");
    } catch (error) {
      setCreateTopicStatus("");
      setErrorText(`Failed to create topic: ${toErrorMessage(error)}`);
    }
  };

  const onDeleteTopic = async () => {
    if (!selectedTopic) {
      return;
    }

    const confirmed = window.confirm(
      `Delete topic '${selectedTopic}'? This operation is irreversible.`
    );
    if (!confirmed) {
      return;
    }

    try {
      const response = await deleteTopic(selectedTopic);
      setTopicDeleteStatus(`Topic '${response.deletedTopic}' deleted.`);
      setCreateTopicStatus("");
      setTombstoneStatus("");
      setProduceStatus("");
      setErrorText("");
      setSelectedTopic("");
      setTopicDetails(null);
      setMessageResponse(null);
      setSelectedMessage(null);
      await loadTopics();
      await loadOverview();
    } catch (error) {
      setTopicDeleteStatus("");
      setErrorText(`Failed to delete topic: ${toErrorMessage(error)}`);
    }
  };

  const onDeleteMessage = async () => {
    if (!selectedTopic || !selectedMessage) {
      return;
    }

    if (!selectedMessage.key) {
      setErrorText("Selected message has no key. Tombstone delete requires a key.");
      return;
    }

    const confirmed = window.confirm(
      `Write tombstone for key '${selectedMessage.key}' on topic '${selectedTopic}' partition ${selectedMessage.partition}?`
    );
    if (!confirmed) {
      return;
    }

    try {
      const response = await sendTombstone(selectedTopic, {
        key: selectedMessage.key,
        partition: selectedMessage.partition,
      });

      setTombstoneStatus(
        `Tombstone written at offset ${response.baseOffset}. ${response.note}`
      );
      setErrorText("");
      await loadMessages("latest");
    } catch (error) {
      setTombstoneStatus("");
      setErrorText(`Failed to delete message: ${toErrorMessage(error)}`);
    }
  };

  const canPageBackward = Boolean(messageResponse?.hasOlder);
  const canPageForward = Boolean(messageResponse?.hasNewer);

  return (
    <div className="app-shell">
      <header className="app-header">
        <div>
          <h1>Kafka Dev UI</h1>
          <p>Lightweight explorer for topics, messages, producers, and consumer groups.</p>
        </div>
        <button
          className="ghost-button"
          onClick={() => {
            void loadOverview();
            void loadTopics();
            void loadConsumerGroups();
            if (selectedTopic) {
              void loadTopic(selectedTopic);
            }
          }}
        >
          Refresh
        </button>
      </header>

      {errorText && <div className="error-banner">{errorText}</div>}
      {produceStatus && <div className="success-banner">{produceStatus}</div>}
      {createTopicStatus && <div className="success-banner">{createTopicStatus}</div>}
      {topicDeleteStatus && <div className="success-banner">{topicDeleteStatus}</div>}
      {tombstoneStatus && <div className="success-banner">{tombstoneStatus}</div>}

      <section className="stats-grid">
        <article className="stat-card">
          <span>Brokers</span>
          <strong>{loadingOverview ? "..." : cluster?.brokerCount ?? 0}</strong>
        </article>
        <article className="stat-card">
          <span>Topics</span>
          <strong>{loadingTopics ? "..." : cluster?.topicCount ?? topics.length}</strong>
        </article>
        <article className="stat-card">
          <span>Partitions</span>
          <strong>{loadingOverview ? "..." : cluster?.partitionCount ?? 0}</strong>
        </article>
        <article className="stat-card">
          <span>Cluster ID</span>
          <strong>{cluster?.clusterId || "n/a"}</strong>
        </article>
      </section>

      <div className="content-layout">
        <aside className="sidebar">
          <div className="sidebar-header">
            <h2>Topics</h2>
            <small>{topics.length}</small>
          </div>
          <input
            className="text-input"
            placeholder="Search topics"
            value={topicFilter}
            onChange={(event) => setTopicFilter(event.target.value)}
          />

          <div className="topic-list">
            {loadingTopics && <p className="muted">Loading topics...</p>}
            {!loadingTopics && filteredTopics.length === 0 && (
              <p className="muted">No topics found.</p>
            )}
            {filteredTopics.map((topic) => (
              <button
                key={topic.name}
                className={`topic-item ${selectedTopic === topic.name ? "active" : ""}`}
                onClick={() => {
                  setSelectedTopic(topic.name);
                  setActiveTab("topic");
                }}
              >
                <span className="topic-list-name">{topic.name}</span>
                <small>
                  {topic.partitionCount}p / rf {topic.replicationFactor}
                </small>
              </button>
            ))}
          </div>
        </aside>

        <main className="main-panel">
          <div className="tab-strip">
            {(["topic", "messages", "produce", "groups"] as Tab[]).map((tab) => (
              <button
                key={tab}
                className={`tab-button ${activeTab === tab ? "active" : ""}`}
                onClick={() => setActiveTab(tab)}
              >
                {tab === "topic" && "Topic Details"}
                {tab === "messages" && "Message Browser"}
                {tab === "produce" && "Produce"}
                {tab === "groups" && "Consumer Groups"}
              </button>
            ))}
          </div>

          {activeTab === "topic" && (
            <section className="panel-section">
              <h2>Create Topic</h2>
              <form className="inline-form" onSubmit={(event) => void onCreateTopicSubmit(event)}>
                <label>
                  Topic Name
                  <input
                    type="text"
                    value={newTopicName}
                    onChange={(event) => setNewTopicName(event.target.value)}
                    placeholder="orders.v1"
                  />
                </label>

                <label>
                  Partitions
                  <input
                    type="number"
                    min={1}
                    value={newTopicPartitions}
                    onChange={(event) => setNewTopicPartitions(event.target.value)}
                  />
                </label>

                <label>
                  Replication Factor
                  <input
                    type="number"
                    min={1}
                    value={newTopicReplication}
                    onChange={(event) => setNewTopicReplication(event.target.value)}
                  />
                </label>

                <button type="submit">Create Topic</button>
              </form>

              <hr className="section-divider" />
              <h2>{selectedTopic || "No topic selected"}</h2>
              {selectedTopic && (
                <div className="topic-action-row">
                  <button className="danger-button" onClick={() => void onDeleteTopic()}>
                    Delete Topic
                  </button>
                </div>
              )}
              {loadingTopicDetails && <p className="muted">Loading topic details...</p>}
              {!loadingTopicDetails && topicDetails && (
                <>
                  <div className="summary-row">
                    <span>Partitions: {topicDetails.partitionCount}</span>
                    <span>Replication Factor: {topicDetails.replicationFactor}</span>
                    <span>Controller: {cluster?.controller ?? "n/a"}</span>
                  </div>
                  <div className="table-wrap">
                    <table>
                      <thead>
                        <tr>
                          <th>Partition</th>
                          <th>Leader</th>
                          <th>Replicas</th>
                          <th>ISR</th>
                          <th>Low Offset</th>
                          <th>High Offset</th>
                        </tr>
                      </thead>
                      <tbody>
                        {topicDetails.partitions.map((partitionRow) => (
                          <tr key={partitionRow.partitionId}>
                            <td>{partitionRow.partitionId}</td>
                            <td>{partitionRow.leader}</td>
                            <td>{partitionRow.replicas.join(", ")}</td>
                            <td>{partitionRow.isr.join(", ")}</td>
                            <td>{partitionRow.lowOffset}</td>
                            <td>{partitionRow.highOffset}</td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                </>
              )}
            </section>
          )}

          {activeTab === "messages" && (
            <section className="panel-section">
              <h2>Message Browser: {selectedTopic || "No topic selected"}</h2>
              <div className="control-row">
                <label>
                  Partition
                  <select
                    value={partition}
                    onChange={(event) => setPartition(Number(event.target.value))}
                  >
                    {topicDetails?.partitions.map((entry) => (
                      <option key={entry.partitionId} value={entry.partitionId}>
                        {entry.partitionId}
                      </option>
                    ))}
                  </select>
                </label>

                <label>
                  Start From
                  <select
                    value={startFrom}
                    onChange={(event) =>
                      setStartFrom(event.target.value as "latest" | "earliest" | "offset")
                    }
                  >
                    <option value="latest">Latest</option>
                    <option value="earliest">Earliest</option>
                    <option value="offset">Custom Offset</option>
                  </select>
                </label>

                <label>
                  Custom Offset
                  <input
                    type="number"
                    value={customOffset}
                    onChange={(event) => setCustomOffset(event.target.value)}
                    disabled={startFrom !== "offset"}
                  />
                </label>

                <label>
                  Limit
                  <select
                    value={messageLimit}
                    onChange={(event) => setMessageLimit(Number(event.target.value))}
                  >
                    <option value={25}>25</option>
                    <option value={50}>50</option>
                    <option value={100}>100</option>
                    <option value={200}>200</option>
                  </select>
                </label>

                <button onClick={() => void loadMessages()} disabled={loadingMessages || !selectedTopic}>
                  {loadingMessages ? "Loading..." : "Load"}
                </button>
              </div>

              {messageResponse && (
                <div className="summary-row">
                  <span>Requested Offset: {messageResponse.requestedOffset}</span>
                  <span>Range: {messageResponse.lowOffset} - {messageResponse.highOffset}</span>
                  <span>Messages: {messageResponse.count}</span>
                </div>
              )}

              <div className="table-wrap message-table">
                <table>
                  <thead>
                    <tr>
                      <th>Offset</th>
                      <th>Partition</th>
                      <th>Timestamp</th>
                      <th>Key</th>
                      <th>Value</th>
                    </tr>
                  </thead>
                  <tbody>
                    {messageResponse?.messages.map((message) => (
                      <tr
                        key={`${message.partition}-${message.offset}`}
                        className={
                          selectedMessage?.offset === message.offset &&
                          selectedMessage?.partition === message.partition
                            ? "selected-row"
                            : ""
                        }
                        onClick={() => setSelectedMessage(message)}
                      >
                        <td>{message.offset}</td>
                        <td>{message.partition}</td>
                        <td>{message.timestamp || "n/a"}</td>
                        <td>{message.key || "-"}</td>
                        <td>{message.value ? message.value.slice(0, 140) : "null"}</td>
                      </tr>
                    ))}
                    {!messageResponse && (
                      <tr>
                        <td colSpan={5} className="muted center-cell">
                          Load messages to inspect records.
                        </td>
                      </tr>
                    )}
                  </tbody>
                </table>
              </div>

              <div className="control-row">
                <button
                  disabled={!canPageBackward || loadingMessages || !messageResponse}
                  onClick={() => {
                    if (!messageResponse) {
                      return;
                    }
                    const previousOffset = Math.max(
                      messageResponse.lowOffset,
                      messageResponse.requestedOffset - messageLimit
                    );
                    void loadMessages("offset", previousOffset);
                  }}
                >
                  Previous
                </button>
                <button
                  disabled={!canPageForward || loadingMessages || !messageResponse}
                  onClick={() => {
                    if (!messageResponse) {
                      return;
                    }
                    void loadMessages("offset", messageResponse.nextOffset);
                  }}
                >
                  Next
                </button>
              </div>

              {selectedMessage && (
                <div className="json-panel">
                  <div className="panel-header-row">
                    <h3>Selected Message Info</h3>
                    <button className="danger-button" onClick={() => void onDeleteMessage()}>
                      Delete Message (Tombstone)
                    </button>
                  </div>
                  <div className="summary-row">
                    <span>Partition: {selectedMessage.partition}</span>
                    <span>Offset: {selectedMessage.offset}</span>
                    <span>Timestamp: {selectedMessage.timestamp || "n/a"}</span>
                    <span>Key Bytes: {selectedMessage.keyBytes}</span>
                    <span>Value Bytes: {selectedMessage.valueBytes}</span>
                    <span>Headers: {selectedMessage.headersCount}</span>
                  </div>
                  <h3>Payload (JSON Pretty View)</h3>
                  <pre>{selectedMessagePayload}</pre>
                  <h3>Headers</h3>
                  <pre>{JSON.stringify(selectedMessage.headers, null, 2)}</pre>
                </div>
              )}
            </section>
          )}

          {activeTab === "produce" && (
            <section className="panel-section">
              <h2>Produce Message: {selectedTopic || "No topic selected"}</h2>
              <form className="produce-form" onSubmit={(event) => void onProduceSubmit(event)}>
                <label>
                  Key (optional)
                  <input
                    type="text"
                    value={produceKey}
                    onChange={(event) => setProduceKey(event.target.value)}
                    placeholder="order-123"
                  />
                </label>

                <label>
                  Partition (optional)
                  <input
                    type="number"
                    value={producePartition}
                    onChange={(event) => setProducePartition(event.target.value)}
                    placeholder="leave blank for broker assignment"
                  />
                </label>

                <label>
                  JSON Payload
                  <textarea
                    rows={12}
                    value={producePayload}
                    onChange={(event) => setProducePayload(event.target.value)}
                  />
                </label>

                <button type="submit" disabled={!selectedTopic}>
                  Send Message
                </button>
              </form>
            </section>
          )}

          {activeTab === "groups" && (
            <section className="panel-section">
              <div className="panel-header-row">
                <h2>Consumer Groups</h2>
                <button onClick={() => void loadConsumerGroups()}>
                  {loadingGroups ? "Refreshing..." : "Refresh Groups"}
                </button>
              </div>
              {groupsLastUpdatedAt && (
                <p className="muted">Last updated: {new Date(groupsLastUpdatedAt).toLocaleString()}</p>
              )}

              {loadingGroups && <p className="muted">Loading consumer groups...</p>}
              {!loadingGroups && consumerGroups.length === 0 && (
                <p className="muted">No consumer groups found.</p>
              )}

              <div className="table-wrap">
                <table>
                  <thead>
                    <tr>
                      <th>Group ID</th>
                      <th>State</th>
                      <th>Protocol</th>
                      <th>Members</th>
                      <th>Total Lag</th>
                    </tr>
                  </thead>
                  <tbody>
                    {consumerGroups.map((group) => (
                      <tr
                        key={group.groupId}
                        className={expandedGroupId === group.groupId ? "selected-row" : ""}
                        onClick={() => setExpandedGroupId(group.groupId)}
                      >
                        <td>{group.groupId}</td>
                        <td>{group.state || "n/a"}</td>
                        <td>{group.protocolType || "n/a"}</td>
                        <td>{group.memberCount}</td>
                        <td>{group.totalLag}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>

              {consumerGroups
                .filter((group) => group.groupId === expandedGroupId)
                .map((group) => (
                  <div key={group.groupId} className="group-detail-grid">
                    <div>
                      <h3>Members</h3>
                      <div className="table-wrap">
                        <table>
                          <thead>
                            <tr>
                              <th>Member ID</th>
                              <th>Client ID</th>
                              <th>Host</th>
                            </tr>
                          </thead>
                          <tbody>
                            {group.members.map((member) => (
                              <tr key={member.memberId}>
                                <td>{member.memberId}</td>
                                <td>{member.clientId || "n/a"}</td>
                                <td>{member.clientHost || "n/a"}</td>
                              </tr>
                            ))}
                            {group.members.length === 0 && (
                              <tr>
                                <td colSpan={3} className="muted center-cell">No active members.</td>
                              </tr>
                            )}
                          </tbody>
                        </table>
                      </div>
                    </div>

                    <div>
                      <h3>Offsets and Lag</h3>
                      <div className="table-wrap">
                        <table>
                          <thead>
                            <tr>
                              <th>Topic</th>
                              <th>Partition</th>
                              <th>Committed</th>
                              <th>High Offset</th>
                              <th>Lag</th>
                            </tr>
                          </thead>
                          <tbody>
                            {group.offsets.map((offsetRow) => (
                              <tr key={`${offsetRow.topic}-${offsetRow.partition}`}>
                                <td>{offsetRow.topic}</td>
                                <td>{offsetRow.partition}</td>
                                <td>{offsetRow.committedOffset}</td>
                                <td>{offsetRow.highOffset}</td>
                                <td>{offsetRow.lag ?? "n/a"}</td>
                              </tr>
                            ))}
                            {group.offsets.length === 0 && (
                              <tr>
                                <td colSpan={5} className="muted center-cell">
                                  No committed offsets discovered.
                                </td>
                              </tr>
                            )}
                          </tbody>
                        </table>
                      </div>
                    </div>
                  </div>
                ))}
            </section>
          )}
        </main>
      </div>
    </div>
  );
}

export default App;
