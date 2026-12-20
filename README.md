# Never Lose a Move

Distributed Systems PS/UE 2026 (Universität Innsbruck), final project, Problem 2: *Partitioned & Replicated Key-Value Store*.

Group: Dominique Manuel Ciech, Tom Beier, Stefan Hasler

## Idea

[gwent-multiplayer](https://github.com/leo-felde/gwent-multiplayer) is a browser remake of Gwent. Its Node.js server keeps all sessions in the memory of one process, so a crash ends every running match.
We split the server into

- **stateless gateways** that relay moves between the two players of a session, and
- a **partitioned, replicated key-value store** (built from scratch) that holds session metadata and the ordered move log: consistent-hashing ring with virtual nodes, N = 3 replicas, per-request read/write quorums, read repair, hinted hand-off, join/leave with key redistribution.

**Research question:** Can *client-assisted durability* (ack after one replica, both clients buffer the move until a second replica has it) protect acknowledged moves as well as strict quorum replication (W = 2) while lowering commit tail latency, and when does it lose moves?

Details: [`report/main.pdf`](report/main.pdf).

## Repository layout

| Path | Content |
| :--- | :--- |
| `shared/` | Types shared by store, gateway and tests: data model, store API (`types.ts`), client-gateway protocol (`protocol.ts`). |
| `store/` | Key-value store node: in-memory engine with compare-and-set and epoch fencing, write-ahead log with group commit (`engine.ts`, `wal.ts`); consistent-hashing ring (`ring.ts`), membership and failure detector (`membership.ts`), coordinator with N/R/W replication, read repair, hinted hand-off, join/leave (`cluster.ts`); HTTP/JSON API (`http.ts`). |
| `gateway/` | Stateless WebSocket gateway (port of the original `server.js`): move log with gap-free sequence numbers, ack, resume, session takeover; several gateways share the sessions by rendezvous hashing and redirect clients. |
| `client/` | Browser game. `transport.js` (new) and `session.js` form the session layer (gateway list, redirect, resume); the game logic (`gwent.js`) is unchanged. |
| `scripts/` | `smoke.ts` (end-to-end check against Docker Compose), `load.ts` (load generator), `compare.ts` (comparison of the variants), `faults.ts` (crashes, network delay), `trace.ts` (export a match), `bench.ts` (commit latency), `cluster.ts` (status, join, leave), `stack.ts` (local or AWS). |
| `monitoring/` | Prometheus configuration and Grafana dashboard. |
| `deploy/aws/` | Terraform deployment for AWS (one instance per service, three availability zones) and `svc.sh`, which controls the container of an instance. |
| `report/` | LaTeX sources of the report (IEEE template). |

## Running

Requirements: Node.js 24 (runs the TypeScript files directly, no build step) and Docker.

```sh
npm install                 # dev tools (TypeScript) and ws
npm run typecheck
npm test                    # 57 tests: store (single node and cluster), gateways, client transport, Variant B

docker compose up --build -d          # store1-3 (ports 7001-7003), gateway1/2 (8080/8081), client (8000)
# game: open http://localhost:8000 in two browser windows, create a session in one, join in the other
npm run smoke               # end-to-end: kill a store node, kill the owning gateway, join store4; no lost moves
npm run bench -- 10 200     # 10 sessions x 200 moves: commit latency p50/p95/p99
VARIANT=assisted docker compose up -d        # Variant B; default: VARIANT=strict (A)
STORE_W=3 docker compose up -d               # Variant A with another write quorum for moves (default 2)

docker compose --profile scale up -d store4   # extra node, outside the ring
npm run cluster -- join store4        # copy keys to it, then make it a member
npm run cluster -- leave store4       # copy its keys away, then remove it
npm run cluster -- status             # membership, keys, hints and counters per node
npm run cluster -- fault store2 300 0.1       # delay 300 ms / drop 10 % of store2's internal requests

docker compose --profile monitoring up -d     # Grafana: http://localhost:3000, Prometheus: http://localhost:9090
npm run load -- --sessions 12 --seconds 20    # load generator; checks every acknowledged move in the store
npm run load -- --sessions 12 --seconds 20 --faults "5 kill store2; 12 start store2"
npm run faults -- netem store2 40             # 40 ms network delay for store2; "clear store2" removes it
npm run compare -- results 3                  # all variants under the same conditions, 3 repetitions each
npm run trace -- AB12 scripts/traces/m1.json  # export a running match as a trace for the load generator

docker compose --profile "*" down -v          # stop and delete all store data
```

Without Docker: `npm run store` and `npm run gateway` in two terminals (one store node, one gateway), then open `client/index.html`.

## Running on AWS

`deploy/aws/` deploys the system to the AWS Academy Learner Lab (`us-east-1`) with Terraform: one EC2 instance per store node (store1-3 in the zones a, b and c, store4/5 as spare nodes) and per gateway, plus a bench instance for the load generator, Prometheus, Grafana and the client. Every instance builds the same Docker images as Docker Compose from the source, which Terraform uploads to an S3 bucket. The scripts run unchanged on the bench instance; there they read the addresses from `hosts.json` (`HOSTS_FILE`) and control the containers with `deploy/aws/svc.sh` over ssh instead of `docker compose`.

Requirements: Terraform, the Learner Lab started and its AWS credentials in `~/.aws/credentials`, and the lab key `labsuser.pem`.

```sh
cd deploy/aws
terraform init
terraform apply                       # ~2 min, then ~5 min until all instances have built their images
ssh -i labsuser.pem ec2-user@<bench>  # command in the output "bench"
cd nlam
bash deploy/aws/hosts.sh ready        # waits until every instance is ready
node scripts/cluster.ts status
bash deploy/aws/hosts.sh rtt          # round-trip times between the zones (for the report)
nohup node scripts/compare.ts results/aws 3 > compare.log 2>&1 &   # comparison of the variants (MS4)
tail -f compare.log               # Ctrl+C ends only the tail; the comparison goes on without the ssh session
exit
scp -r -i labsuser.pem ec2-user@<bench>:nlam/results/aws ../../results/   # copy the results home
terraform destroy
```

The game runs on `http://<bench>:8000` (output `game`), Grafana on port 3000. After changing the code, `terraform apply` uploads the new source and `bash deploy/aws/hosts.sh rebuild` on the bench instance rebuilds all services. `allowed_cidr` (default `0.0.0.0/0`) restricts who can reach the game, Grafana and ssh. When the lab session ends, AWS stops the instances; after the next start only the bench instance has a new public address.

## Milestones

| MS | Deadline | Content |
| :--- | :--- | :--- |
| MS1 | 03.12.2026 | Architecture, interface contracts, state model, goals, research plan (done) |
| MS2 | 10.12.2026 | Single store node with write-ahead log, gateway with sequence numbers and resume, Docker Compose, automated tests (done) |
| MS3 | 17.12.2026 | Hash ring, N/R/W replication, read repair, hinted hand-off, join/leave, gateway failover (done) |
| MS4 | 07.01.2027 | Variant B (client-assisted durability), load generator, fault injection, Prometheus/Grafana, first comparison (done) |
| MS5 | 14.01.2027 | Experiments, plots, near-final report |

## License

`client/` and `gateway/` are based on gwent-multiplayer by leo-felde, a fork of [Gwent Classic](https://github.com/asundr/gwent-classic) by Arun Sundaram, MIT License with the Commons Clause condition (see `LICENSE-gwent-classic.txt`). Not for sale.
