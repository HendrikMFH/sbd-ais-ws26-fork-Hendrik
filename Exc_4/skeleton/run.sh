#!/bin/sh
set -e

# docker build
docker build -t ordersystem .

# network so the app can reach the db by container name
docker network create ordernet 2>/dev/null || true

# docker run db
docker rm -f orderdb 2>/dev/null || true
docker run -d --name orderdb \
  --network ordernet \
  --env-file debug.env \
  -p 5555:5555 \
  -v orderdata:/var/lib/postgresql/18/docker \
  postgres:18

# give postgres a few seconds to start
sleep 5

# docker run orderservice
docker rm -f orderservice 2>/dev/null || true
docker run -d --name orderservice \
  --network ordernet \
  --env-file debug.env \
  -e DB_HOST=orderdb \
  -p 3000:3000 \
  ordersystem