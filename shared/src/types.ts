// Data model and interface contracts of the key-value store.
// Mirrors Section III (State Model, Interface Contracts, Component Research) of the report.
// MS2: single store node. MS3 adds the ring and replication behind the same API.

/**
 * Version of a stored value: owner epoch and a counter.
 * The epoch belongs to the gateway that owns the session (fencing token);
 * the counter grows with every write of the key.
 */
export interface Version {
  epoch: number;
  counter: number;
}

export interface Stored<T> {
  value: T | null;
  version: Version;
}

export type SessionStatus = "waiting" | "ready" | "running";

export interface SessionValue {
  code: string;
  players: string[];
  status: SessionStatus;
  owner: string;
  logId: string;
  createdAt: number;
}

export type Recipient = string | "*" | "gateway";

export interface LogEntry {
  seq: number;
  sender: string;
  to: Recipient;
  cid?: number;
  type: string;
  payload: unknown;
  epoch: number;
}

export interface LogRead {
  entries: LogEntry[];
  fence: number;
}

export class ConflictError extends Error {
  readonly current: unknown;
  constructor(message: string, current?: unknown) {
    super(message);
    this.name = "ConflictError";
    this.current = current;
  }
}

export interface KvApi {
  get<T>(key: string, r?: number): Promise<Stored<T> | undefined>;
  put<T>(key: string, value: T, opts?: { expected?: Version | null; epoch?: number; w?: number }): Promise<Version>;
  delete(key: string, w?: number): Promise<void>;
  appendLog(key: string, entries: LogEntry[], w?: number): Promise<void>;
  readLog(key: string, fromSeq?: number, r?: number): Promise<LogRead>;
  fenceLog(key: string, epoch: number): Promise<number>;
  deleteLog(key: string, w?: number): Promise<void>;
}

export interface ReplicationStrategy {
  readonly name: "single-node" | "strict-quorum" | "client-assisted";
  ackQuorum(n: number): number;
  durableQuorum(n: number): number;
}
