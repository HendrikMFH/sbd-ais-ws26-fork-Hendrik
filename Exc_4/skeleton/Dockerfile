# ---------- Stage 1: build ----------
FROM golang:1.27 AS builder

WORKDIR /app
COPY . .

RUN chmod +x scripts/build-application.sh \
 && ./scripts/build-application.sh

# ---------- Stage 2: run ----------
FROM alpine AS run

WORKDIR /app
COPY --from=builder /app/ordersystem /app/ordersystem

EXPOSE 3000
CMD ["/app/ordersystem"]
