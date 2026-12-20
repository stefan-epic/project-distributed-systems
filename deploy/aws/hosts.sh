#!/bin/bash
# Run on the bench instance.
#   deploy/aws/hosts.sh ready     wait until every instance has finished its setup
#   deploy/aws/hosts.sh rebuild   after "terraform apply" uploaded new source: rebuild every service
#   deploy/aws/hosts.sh rtt       round-trip times between store1, store2 and store3 (zones a, b, c)
set -euo pipefail
SSH=(ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -o ConnectTimeout=5)
IPS=$(node -e 'for (const h of Object.values(require(process.env.HOSTS_FILE))) console.log(h.ip)')

case "${1:-}" in
  ready)
    for ip in $IPS; do
      until "${SSH[@]}" "ec2-user@$ip" test -f /opt/nlam/READY 2>/dev/null; do echo "waiting for $ip"; sleep 10; done
    done
    echo "all instances are ready" ;;
  rebuild)
    for ip in $IPS; do "${SSH[@]}" "ec2-user@$ip" sudo /opt/nlam/svc.sh rebuild & done
    wait
    BUCKET=$("${SSH[@]}" "ec2-user@$(echo "$IPS" | head -1)" grep BUCKET /opt/nlam/service.env | cut -d= -f2)
    aws s3 cp "s3://$BUCKET/src.zip" /tmp/src.zip --quiet
    unzip -q -o /tmp/src.zip -d "$HOME/nlam"
    echo "all services rebuilt" ;;
  rtt)
    ip() { node -e "console.log(require(process.env.HOSTS_FILE).$1.ip)"; }
    for pair in "store1 store2" "store1 store3" "store2 store3"; do
      set -- $pair
      echo "$1 -> $2: $("${SSH[@]}" "ec2-user@$(ip "$1")" ping -q -c 50 -i 0.2 "$(ip "$2")" | tail -1)"
    done ;;
  *) echo "usage: deploy/aws/hosts.sh ready | rebuild | rtt" >&2; exit 1 ;;
esac
