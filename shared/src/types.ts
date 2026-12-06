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

/** Stored value of a key; value null = tombstone (deleted). */
export interface Stored<T> {
  value: T | null;
  version: Version;
}

/** session:<code> */
export type SessionStatus = "waiting" | "ready" | "running";

export interface SessionValue {
  code: string;
  /** player ids, creator first */
  players: string[];
  status: SessionStatus;
  /** gateway that currently owns the session */
  owner: string;
  /** id of the move log (key log:<logId>); unique per created session, so that a deleted log
   *  that a stale replica brings back never mixes with a new session that reuses the code */
  logId: string;
  createdAt: number; // ms since epoch
}

/** Recipient of a log entry: a player id, both players ("*") or only the gateway. */
export type Recipient = string | "*" | "gateway";

/**
 * One entry of log:<code>. The gateway that owns the session assigns gap-free sequence
 * numbers, so the log defines one total order of all messages of a session.
 */
export interface LogEntry {
  seq: number;
  /** player id or "gateway" for messages the gateway generates (coinToss, start) */
  sender: string;
  to: Recipient;
  /** id of the client message this entry answers (for duplicate detection); absent for gateway entries */
  cid?: number;
  type: string;
  /** the game message as the client sent it (or as the gateway generated it) */
  payload: unknown;
  epoch: number;
}

/** Result of reading a log. */
export interface LogRead {
  entries: LogEntry[];
  /** highest epoch the log has been fenced with; appends with a lower epoch are rejected */
  fence: number;
}

/** Thrown by a store client when a conditional operation fails. */
export class ConflictError extends Error {
  readonly current: unknown;
  constructor(message: string, current?: unknown) {
    super(message);
    this.name = "ConflictError";
    this.current = current;
  }
}

/**
 * Gateway -> store API (HTTP/JSON). r / w = number of replicas that must answer.
 * In MS2 there is one node, so r and w are accepted but have no effect yet.
 */
export interface KvApi {
  get<T>(key: string, r?: number): Promise<Stored<T> | undefined>;
  /**
   * Conditional put. expected undefined = unconditional, null = key must not exist,
   * Version = current version must be equal. epoch = epoch of the writer; a write with an
   * epoch lower than the stored one is rejected (fencing).
   */
  put<T>(key: string, value: T, opts?: { expected?: Version | null; epoch?: number; w?: number }): Promise<Version>;
  delete(key: string, w?: number): Promise<void>;
  /** Appends entries atomically (all or none). Idempotent per seq. */
  appendLog(key: string, entries: LogEntry[], w?: number): Promise<void>;
  readLog(key: string, fromSeq?: number, r?: number): Promise<LogRead>;
  /** Raises the fence of a log to epoch (never lowers it). Returns the new fence. */
  fenceLog(key: string, epoch: number): Promise<number>;
  deleteLog(key: string, w?: number): Promise<void>;
}

/**
 * Pluggable replication strategy, so that both research variants run on the same code path.
 * Variant A (strict quorum): ack after W = 2 of N = 3 replicas.
 * Variant B (client-assisted durability): ack after W = 1, durable-ack (dack) once Q = 2 replicas hold the entry.
 */
export interface ReplicationStrategy {
  readonly name: "single-node" | "strict-quorum" | "client-assisted";
  /** Replicas that must confirm before the gateway may send ack(seq). */
  ackQuorum(n: number): number;
  /** Replicas that must hold an entry before the gateway may send dack(seq). */
  durableQuorum(n: number): number;
}
