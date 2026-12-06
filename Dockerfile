# One Dockerfile, two images:
#   docker build --build-arg CMD=api    -t tessera-api .
#   docker build --build-arg CMD=worker -t tessera-worker .
# Build stage
FROM golang:1.24-alpine AS builder

ARG CMD=api

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 go build \
    -trimpath \
    -ldflags="-s -w" \
    -o /out/app \
    ./cmd/${CMD}


# Runtime stage
FROM alpine:3.20

RUN apk add --no-cache ca-certificates \
    && adduser -D -u 10001 app \
    && mkdir /data \
    && chown app:app /data

WORKDIR /

COPY --from=builder --chown=app:app /out/app /app

USER 10001:10001

ENTRYPOINT ["/app"]
