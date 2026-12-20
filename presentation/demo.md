# Live demo (about 4 minutes)

Shows fault recovery and horizontal scaling in real time on AWS, as in the report. Locally the same commands work against Docker Compose (game on `http://localhost:8000`, Grafana on `http://localhost:3000`); there store4 has to be started first with `docker compose --profile scale up -d store4`, on AWS it runs from the start.

## Before the talk (30 min ahead)

```sh
cd deploy/aws && terraform apply          # ~7 min until all instances are ready
ssh -i labsuser.pem ec2-user@<bench>      # output "bench"
cd nlam && bash deploy/aws/hosts.sh
```

Open in the browser: Grafana (`http://<bench>:3000`, dashboard "Never Lose a Move") and the game twice (`http://<bench>:8000`, one normal and one private window). Start background load on the bench instance so that Grafana shows traffic:

```sh
node scripts/load.ts --sessions 12 --seconds 900 --speed 5 --out /tmp/demo.json &
```

## During the talk

1. **Start a match.** Window 1 creates a session, window 2 joins with the code. Play a few cards.
2. **Find its gateway and crash it together with a store node.**
   ```sh
   node scripts/cluster.ts owner <code>          # e.g. gateway1
   node scripts/faults.ts kill store1 gateway1
   ```
   Both players are moved to the other gateway within about two seconds and the match continues with all moves. Grafana: availability drops for store1 and gateway1, "Recovery" shows the takeovers, "Undurable" stays at 0 for Variant A.
3. **Scale out.** `node scripts/cluster.ts join store4`. Grafana: "Keys" shows store4 receiving its ring segments, moves per second stay flat. Play another card.
4. **Clean up for the Q&A.** `node scripts/faults.ts start store1 gateway1`.

## If something fails

- A window does not react for more than 5 s: reload it; the other player keeps the session for 20 s.
- `cluster.ts owner` prints "no such session": the code was typed wrong.
- The lab session ended: start the lab, `terraform apply` again (new bench address).
