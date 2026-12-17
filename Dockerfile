FROM golang:1.27.5-trixie AS build

WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal

# Build cgo against glibc on the target architecture.
RUN CGO_ENABLED=1 go build -o /go/bin/aws-s3-reverse-proxy ./cmd/aws-s3-reverse-proxy

FROM cgr.dev/chainguard/wolfi-base:latest@sha256:349d1adbd25aa286f696c7b98fecf82e61949dffb6bc10f408958125ef678464

WORKDIR /proxy

# Wolfi fixes CVE-2026-38753 and CVE-2026-38754 in BusyBox 1.38.0-r0.
# Keep the IDs used by existing cache volumes.
RUN apk upgrade --no-cache && \
    apk add --no-cache 'busybox>=1.38.0-r0' && \
    addgroup -S -g 102 proxygroup && \
    adduser -S -D -u 101 -G proxygroup proxyuser

USER proxyuser

COPY --from=build /go/bin/aws-s3-reverse-proxy /proxy

ENTRYPOINT [ "/proxy/aws-s3-reverse-proxy" ]
