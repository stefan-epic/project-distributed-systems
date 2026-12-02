// Interface contracts of the key-value store (MS1).
// Mirrors Section III (State Model, Interface Contracts, Component Research) of the report.
// Implementation follows in MS2 (single node) and MS3 (ring + replication).

/** Version of a stored value: owner epoch of the session and a counter within that epoch. */
export interface Version {
  epoch: number;
  counter: number;
}

/** session:<code> */
export type SessionStatus = "waiting" | "ready" | "running" | "finished";

export interface SessionValue {
  players: string[];
  status: SessionStatus;
  firstPlayer?: string;
  redrawCounter: number;
  createdAt: number; // ms since epoch
  ttlMs: number;
}

/** One entry of log:<code>; the log is a map from sequence number to entry. */
export interface LogEntry {
  seq: number;
  sender: string;
  type: string;
  payload: unknown;
  epoch: number;
}

/** player:<id> */
export interface PlayerValue {
  sessionCode: string | null;
  lastSeen: number;
}

export interface Stored<T> {
  value: T | null; // null = tombstone
  version: Version;
}

/** Gateway -> store API (HTTP/JSON). r / w = number of replicas that must answer. */
export interface KvApi {
  get<T>(key: string, r: number): Promise<Stored<T> | undefined>;
  put<T>(key: string, value: T, expected: Version | null, w: number): Promise<Version>;
  delete(key: string, w: number): Promise<void>;
  appendLog(key: string, entry: LogEntry, w: number): Promise<void>; // idempotent per seq
  readLog(key: string, fromSeq: number, r: number): Promise<LogEntry[]>;
}

/**
 * Pluggable replication strategy, so that both research variants run on the same code path.
 * Variant A (strict quorum): ack after W = 2 of N = 3 replicas.
 * Variant B (client-assisted durability): ack after W = 1, durable-ack (dack) once Q = 2 replicas hold the entry.
 */
export interface ReplicationStrategy {
  readonly name: "strict-quorum" | "client-assisted";
  /** Replicas that must confirm before the gateway may send ack(seq). */
  ackQuorum(n: number): number;
  /** Replicas that must hold an entry before the gateway may send dack(seq). */
  durableQuorum(n: number): number;
}
