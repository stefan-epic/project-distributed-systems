// Replication strategies (see ReplicationStrategy in shared/src/types.ts).
// MS2 has a single store node, so every write is acknowledged by exactly one replica.
// MS3 adds strict quorum (Variant A), MS4 client-assisted durability (Variant B).
import type { ReplicationStrategy } from "../../shared/src/types.ts";

export const singleNode: ReplicationStrategy = {
  name: "single-node",
  ackQuorum: () => 1,
  durableQuorum: () => 1,
};
