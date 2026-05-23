# syntax=docker/dockerfile:1.7

# Multi-stage build: produces three small static binaries (collector, api, detector).
# The target stage is selected by `--target` or by the compose service config.

FROM golang:1.23-alpine AS builder
WORKDIR /src

# Cache dependencies
COPY go.mod go.sum* ./
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    go mod download

COPY . .

ARG SERVICE
ARG VERSION=dev
ARG COMMIT=unknown

RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=linux \
    go build -trimpath \
      -ldflags "-s -w -X main.version=${VERSION} -X main.commit=${COMMIT}" \
      -o /out/kaflens-${SERVICE} ./cmd/${SERVICE}

# ---- Runtime ---------------------------------------------------------------
FROM gcr.io/distroless/static-debian12:nonroot AS runtime
ARG SERVICE
WORKDIR /app
COPY --from=builder /out/kaflens-${SERVICE} /app/kaflens

USER nonroot:nonroot
ENTRYPOINT ["/app/kaflens"]
