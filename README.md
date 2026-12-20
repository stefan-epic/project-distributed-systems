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
| `presentation/` | Slides of the final presentation (`slides.tex`, LaTeX Beamer, uses the figures in `report/figures`) and the steps of the live demo (`demo.md`). |
| `scripts/` | `smoke.ts` (end-to-end check against Docker Compose), `load.ts` (load generator), `faults.ts` (crashes, network delay), `bench.ts` (commit latency), `cluster.ts` (status, join, leave, owner of a session), `experiments.ts` (MS5 experiments), `stack.ts` (local or AWS), `package.sh` (builds the final submission in `dist/`). |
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
npm run faults -- replicas store2 300         # delay the requests from other store nodes to store2 by 300 ms

docker compose --profile monitoring up -d     # Grafana: http://localhost:3000, Prometheus: http://localhost:9090
npm run load -- --sessions 12 --seconds 20    # load generator; checks every acknowledged move in the store
npm run load -- --sessions 12 --seconds 20 --faults "5 kill store2; 12 start store2"
npm run faults -- netem store2 40             # 40 ms network delay for store2; "clear store2" removes it
node scripts/experiments.ts results/local load,slow,crash,elastic 3   # MS5 experiments
python3 report/figures/make_plots.py results/aws report/figures      # plots of the experiments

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
bash deploy/aws/hosts.sh              # waits until every instance is ready
node scripts/cluster.ts status
bash deploy/aws/rtt.sh                # round-trip times between the zones (for the report)
nohup node scripts/experiments.ts results/aws load,slow,crash,elastic 3 > experiments.log 2>&1 &   # MS5, about 2 h
tail -f experiments.log               # Ctrl+C ends only the tail; the experiments go on without the ssh session
exit
scp -r -i labsuser.pem ec2-user@<bench>:nlam/results/aws ../../results/   # copy the results home
terraform destroy
```

The game runs on `http://<bench>:8000` (output `game`), Grafana on port 3000. After changing the code, `terraform destroy` and `terraform apply` build everything again. When the lab session ends, AWS stops the instances; after the next start the experiments script continues where it stopped (results that exist are kept), only the bench instance has a new public address.

## Milestones

| MS | Deadline | Content |
| :--- | :--- | :--- |
| MS1 | 03.12.2026 | Architecture, interface contracts, state model, goals, research plan (done) |
| MS2 | 10.12.2026 | Single store node with write-ahead log, gateway with sequence numbers and resume, Docker Compose, automated tests (done) |
| MS3 | 17.12.2026 | Hash ring, N/R/W replication, read repair, hinted hand-off, join/leave, gateway failover (done) |
| MS4 | 07.01.2027 | Variant B (client-assisted durability), load generator, fault injection, Prometheus/Grafana, first comparison (done) |
| MS5 | 14.01.2027 | Experiments on AWS, plots, near-final report |
| Final | 21.01.2027, 23:59 | Final report, presentation and live demo (talks on 22.01. and 29.01.2027) |

### Still to do for us

**MS4 (07.01.2027): the system must run on AWS by then**
- Start the AWS Learner Lab, put its credentials into `~/.aws/credentials` and `labsuser.pem` into `deploy/aws`, and deploy the system as described in "Running on AWS".
- Run the comparison of the variants on AWS from branch `ms4` (`scripts/compare.ts`, see "Running on AWS" there), copy the results home and replace the local numbers and the testbed description in the report with the AWS results.
- Browser test on AWS: play one match in two windows on `http://<bench>:8000`, kill the gateway of the match during the game (`node scripts/faults.ts kill gateway1` on the bench instance) and check that the game continues without lost moves.
- Read the code and the report on branch `ms4` and tell Tom what should change; copy the report to Overleaf and submit `project_ms4_report_<id>.pdf` and `project_ms4_source_<id>.zip` on OLAT.
- `terraform destroy` after every session: the lab budget is limited.

**MS5 (14.01.2027)**
- Run the four experiments on AWS (`scripts/experiments.ts` on branch `ms5`, about 2 h); if possible in the same lab session as the MS4 comparison.
- Create the plots with `report/figures/make_plots.py`.
- Fill the red TODOs in the report (round-trip times, results of the four experiments, discussion, conclusions, abstract) and keep it within 8 pages without references.
- Check the Method section, copy the report to Overleaf and submit on OLAT.

**Final submission (21.01.2027, 23:59)**
- Fill the result slides of the presentation with the AWS numbers; every claim must match the report.
- Decide who presents which part (15 min talk, 5 min Q&A); everyone should be able to explain the two variants and the takeover.
- Rehearse the live demo on AWS, including the start of the lab and `terraform apply` 30 min before the talk.
- Build the three submission files and submit them on OLAT.

## License

`client/` and `gateway/` are based on gwent-multiplayer by leo-felde, a fork of [Gwent Classic](https://github.com/asundr/gwent-classic) by Arun Sundaram, MIT License with the Commons Clause condition (see `LICENSE-gwent-classic.txt`). Not for sale.
