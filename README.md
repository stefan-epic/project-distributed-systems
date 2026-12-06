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
| `store/` | Key-value store node: in-memory engine with compare-and-set and epoch fencing, write-ahead log with group commit, HTTP/JSON API. |
| `gateway/` | Stateless WebSocket gateway (port of the original `server.js`): move log with gap-free sequence numbers, ack, resume, session takeover. |
| `client/` | Browser game. `transport.js` (new) and `session.js` form the session layer; the game logic (`gwent.js`) is unchanged. |
| `scripts/` | `smoke.ts` (end-to-end check against Docker Compose), `bench.ts` (commit latency). |
| `report/` | LaTeX sources of the report (IEEE template). |

## Running

Requirements: Node.js 24 (runs the TypeScript files directly, no build step) and Docker.

```sh
npm install                 # dev tools (TypeScript) and ws
npm run typecheck
npm test                    # 26 tests: store, gateway, client transport

docker compose up --build -d
# game: open http://localhost:8000 in two browser windows, create a session in one, join in the other
npm run smoke               # end-to-end: gateway restart, store kill, no lost moves
npm run bench -- 10 200     # 10 sessions x 200 moves: commit latency p50/p95/p99
docker compose down -v      # stop and delete the store data
```

Without Docker: `npm run store` and `npm run gateway` in two terminals, then open `client/index.html`.

## Milestones

| MS | Deadline | Content |
| :--- | :--- | :--- |
| MS1 | 03.12.2026 | Architecture, interface contracts, state model, goals, research plan (done) |
| MS2 | 10.12.2026 | Single store node with write-ahead log, gateway with sequence numbers and resume, Docker Compose, automated tests (done) |
| MS3 | 17.12.2026 | Hash ring, N/R/W replication, read repair, hinted hand-off, join/leave, gateway failover |
| MS4 | 07.01.2027 | Variant B (client-assisted durability), load generator, fault injection, Prometheus/Grafana |
| MS5 | 14.01.2027 | Experiments, plots, near-final report |

## License

`client/` and `gateway/` are based on gwent-multiplayer by leo-felde, a fork of [Gwent Classic](https://github.com/asundr/gwent-classic) by Arun Sundaram, MIT License with the Commons Clause condition (see `LICENSE-gwent-classic.txt`). Not for sale.
