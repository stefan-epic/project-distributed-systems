// The two compared replication strategies for game moves.
//   strict    Variant A: a move is acknowledged after W replicas stored it (W = 2; 1 and 3 for reference).
//   assisted  Variant B: a move is acknowledged after one replica stored it; both clients keep
//             it in a buffer until a second replica has it (client-assisted durability).
// Session metadata, fences and entries created by the gateway always use the
// store client's write quorum (2), in every variant.
export type VariantName = "strict" | "assisted";

export interface ReplicationStrategy {
  readonly name: VariantName;
  readonly ackQuorum: number;
  readonly durableQuorum: number;
}

export function strategy(name: string | undefined, w: number): ReplicationStrategy {
  if (name === undefined || name === "" || name === "strict") return { name: "strict", ackQuorum: w, durableQuorum: w };
  if (name === "assisted") return { name: "assisted", ackQuorum: 1, durableQuorum: 2 };
  throw new Error(`unknown variant "${name}" (strict | assisted)`);
}
