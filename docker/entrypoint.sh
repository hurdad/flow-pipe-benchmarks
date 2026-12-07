#!/bin/sh
# Give an arbitrary --user uid a passwd entry so Hadoop/Spark can name it.
if ! getent passwd "$(id -u)" >/dev/null 2>&1; then
  echo "bench:x:$(id -u):$(id -g):benchmark user:${HOME:-/tmp}:/bin/sh" >> /etc/passwd
fi
exec "$@"
