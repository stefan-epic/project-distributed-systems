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
| `client/` | Browser game (original code). Only `session.js` will be changed (message envelope, move buffer, resume); `gwent.js` stays untouched. |
| `gateway/` | Original `server.js` (Node.js + `ws`); will become the stateless gateway (sequence numbers, resume, redirect). |
| `store/` | Key-value store in TypeScript. MS1: interface contracts in `src/types.ts`. |
| `report/` | LaTeX sources of the report (IEEE template). |

## Running the original game (current state)

```sh
cd gateway
npm install
node server.js          # WebSocket server on localhost:8080
```

Then open `client/index.html` in two browser windows, create a session in one and join it with the code in the other.

## Milestones

| MS | Deadline | Content |
| :--- | :--- | :--- |
| MS1 | 03.12.2026 | Architecture, interface contracts, state model, goals, research plan |
| MS2 | 10.12.2026 | Single store node with write-ahead log, gateway with sequence numbers and resume, Docker Compose, automated tests |
| MS3 | 17.12.2026 | Hash ring, N/R/W replication, read repair, hinted hand-off, join/leave, gateway failover |
| MS4 | 07.01.2027 | Variant B (client-assisted durability), load generator, fault injection, Prometheus/Grafana |
| MS5 | 14.01.2027 | Experiments, plots, near-final report |

## License

`client/` and `gateway/` are based on gwent-multiplayer by leo-felde, a fork of [Gwent Classic](https://github.com/asundr/gwent-classic) by Arun Sundaram, MIT License with the Commons Clause condition (see `LICENSE-gwent-classic.txt`). Not for sale.
