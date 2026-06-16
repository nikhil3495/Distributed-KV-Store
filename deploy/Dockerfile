# Multi-stage build for Google-Style Distributed KV Store
FROM golang:1.22-alpine AS builder

WORKDIR /app

# Install git/build-base if needed
RUN apk add --no-cache git build-base

# Copy dependency files
COPY go.mod go.sum ./
RUN go mod download

# Copy source code
COPY cmd/ ./cmd/
COPY internal/ ./internal/

# Build static binary
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-w -s" -o /distributed-kv cmd/server/main.go

# Minimal runner image
FROM alpine:latest

WORKDIR /

# Copy binary from builder
COPY --from=builder /distributed-kv /distributed-kv

# Expose gRPC port and Prometheus metrics port
EXPOSE 50051 2112

ENTRYPOINT ["/distributed-kv"]
