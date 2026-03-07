import {
  CreateTopicPayload,
  CreateTopicResponse,
  DeleteTopicResponse,
  ClusterOverview,
  ConsumerGroup,
  MessageResponse,
  ProducePayload,
  ProduceResponse,
  TombstonePayload,
  TombstoneResponse,
  TopicDetails,
  TopicSummary,
} from "./types";

const apiBaseUrl = process.env.REACT_APP_API_BASE_URL || "https://****.cloud/api";

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const response = await fetch(`${apiBaseUrl}${path}`, {
    headers: {
      "Content-Type": "application/json",
      ...(init?.headers || {}),
    },
    ...init,
  });

  if (!response.ok) {
    const text = await response.text();
    throw new Error(text || `Request failed with status ${response.status}`);
  }

  return response.json() as Promise<T>;
}

export async function fetchClusterOverview(): Promise<ClusterOverview> {
  return request<ClusterOverview>("/brokers");
}

export async function fetchTopics(): Promise<TopicSummary[]> {
  const response = await request<{ count: number; topics: TopicSummary[] }>("/topics");
  return response.topics;
}

export async function createTopic(payload: CreateTopicPayload): Promise<CreateTopicResponse> {
  return request<CreateTopicResponse>("/topics", {
    method: "POST",
    body: JSON.stringify(payload),
  });
}

export async function fetchTopicDetails(name: string): Promise<TopicDetails> {
  return request<TopicDetails>(`/topics/${encodeURIComponent(name)}`);
}

export async function deleteTopic(name: string): Promise<DeleteTopicResponse> {
  return request<DeleteTopicResponse>(`/topics/${encodeURIComponent(name)}`, {
    method: "DELETE",
  });
}

export async function fetchTopicMessages(params: {
  topic: string;
  partition: number;
  from: "latest" | "earliest" | "offset";
  offset?: number;
  limit: number;
}): Promise<MessageResponse> {
  const query = new URLSearchParams({
    partition: String(params.partition),
    from: params.from,
    limit: String(params.limit),
  });

  if (params.from === "offset" && typeof params.offset === "number") {
    query.set("offset", String(params.offset));
  }

  return request<MessageResponse>(
    `/topics/${encodeURIComponent(params.topic)}/messages?${query.toString()}`
  );
}

export async function produceMessage(payload: ProducePayload): Promise<ProduceResponse> {
  return request<ProduceResponse>("/produce", {
    method: "POST",
    body: JSON.stringify(payload),
  });
}

export async function sendTombstone(
  topic: string,
  payload: TombstonePayload
): Promise<TombstoneResponse> {
  return request<TombstoneResponse>(`/topics/${encodeURIComponent(topic)}/tombstone`, {
    method: "POST",
    body: JSON.stringify(payload),
  });
}

export async function fetchConsumerGroups(): Promise<ConsumerGroup[]> {
  const response = await request<{ count: number; groups: ConsumerGroup[] }>("/consumer-groups");
  return response.groups;
}
