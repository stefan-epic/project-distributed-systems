#!/bin/bash
# Run on the bench instance: round-trip times between store1, store2 and store3 (zones a, b and c).
ip() { node -e "console.log(require(process.env.HOSTS_FILE).$1)"; }
for pair in "store1 store2" "store1 store3" "store2 store3"; do
  set -- $pair
  echo "$1 -> $2: $(ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR "ec2-user@$(ip "$1")" ping -q -c 50 -i 0.2 "$(ip "$2")" | tail -1)"
done
