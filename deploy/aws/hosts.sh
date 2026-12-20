#!/bin/bash
# Run on the bench instance: waits until every instance has built its image and started its service.
for ip in $(node -e 'console.log(Object.values(require(process.env.HOSTS_FILE)).join(" "))'); do
  until ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR "ec2-user@$ip" test -f /opt/nlam/READY 2>/dev/null; do
    echo "waiting for $ip"
    sleep 10
  done
done
echo "all instances are ready"
