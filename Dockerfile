# Build stage
FROM golang:1.25-alpine AS builder

RUN apk add --no-cache git ca-certificates

WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /bin/gotaskq ./cmd/gotaskq
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /bin/gotaskq-worker ./cmd/worker

# Server image
FROM alpine:3.20 AS server

RUN apk add --no-cache ca-certificates tzdata
COPY --from=builder /bin/gotaskq /usr/local/bin/gotaskq

EXPOSE 50051 8080 9090

ENTRYPOINT ["gotaskq"]

# Worker image
FROM alpine:3.20 AS worker

RUN apk add --no-cache ca-certificates tzdata
COPY --from=builder /bin/gotaskq-worker /usr/local/bin/gotaskq-worker

EXPOSE 9091

ENTRYPOINT ["gotaskq-worker"]