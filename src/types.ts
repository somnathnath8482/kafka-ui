export interface Broker {
  nodeId: number;
  host: string;
  port: number;
  rack?: string | null;
}

export interface ClusterOverview {
  brokers: Broker[];
  brokerCount: number;
  topicCount: number;
  partitionCount: number;
  clusterId: string | null;
  controller: number | null;
  metadataTimestamp: string;
}

export interface TopicSummary {
  name: string;
  partitionCount: number;
  replicationFactor: number;
}

export interface TopicPartition {
  partitionId: number;
  leader: number;
  replicas: number[];
  isr: number[];
  lowOffset: number;
  highOffset: number;
}

export interface TopicDetails {
  name: string;
  partitionCount: number;
  replicationFactor: number;
  partitions: TopicPartition[];
}

export interface KafkaMessage {
  partition: number;
  offset: number;
  key: string | null;
  value: string | null;
  timestamp: string | null;
  headers: Record<string, string | null>;
  keyBytes: number;
  valueBytes: number;
  totalBytes: number;
  headersCount: number;
}

export interface MessageResponse {
  topic: string;
  partition: number;
  from: string;
  requestedOffset: number;
  lowOffset: number;
  highOffset: number;
  limit: number;
  count: number;
  nextOffset: number;
  hasOlder: boolean;
  hasNewer: boolean;
  messages: KafkaMessage[];
}

export interface ProducePayload {
  topic: string;
  key?: string;
  partition?: number;
  value: unknown;
}

export interface ProduceResponse {
  status: string;
  topic: string;
  partition: number;
  baseOffset: string;
  logAppendTime: string | null;
}

export interface CreateTopicPayload {
  name: string;
  numPartitions: number;
  replicationFactor: number;
}

export interface CreateTopicResponse {
  status: string;
  topic: string;
  numPartitions: number;
  replicationFactor: number;
}

export interface DeleteTopicResponse {
  status: string;
  deletedTopic: string;
}

export interface TombstonePayload {
  key: string;
  partition?: number;
}

export interface TombstoneResponse {
  status: string;
  topic: string;
  partition: number;
  baseOffset: string;
  note: string;
}

export interface ConsumerGroupMember {
  memberId: string;
  clientId: string | null;
  clientHost: string | null;
}

export interface ConsumerGroupOffset {
  topic: string;
  partition: number;
  committedOffset: number;
  highOffset: number;
  lag: number | null;
}

export interface ConsumerGroup {
  groupId: string;
  protocolType: string | null;
  state: string | null;
  members: ConsumerGroupMember[];
  memberCount: number;
  totalLag: number;
  offsets: ConsumerGroupOffset[];
}
