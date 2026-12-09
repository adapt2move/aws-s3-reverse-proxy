FROM golang:1.27.5-alpine3.24 AS build

# build-base (gcc + musl-dev) for cgo. No --platform=$BUILDPLATFORM: this stage
# runs natively per target platform (emulated under QEMU for arm64), so cgo
# builds against that platform's own musl instead of needing a cross-compiler.
RUN apk add -U --no-cache ca-certificates git bash build-base

WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal

RUN CGO_ENABLED=1 go build -o aws-s3-reverse-proxy ./cmd/aws-s3-reverse-proxy && \
    mv ./aws-s3-reverse-proxy /go/bin

FROM alpine:3.24.4

WORKDIR /proxy

# Refresh the runtime packages even when the base tag predates security fixes.
# Minimum versions keep working when Alpine replaces older APK revisions.
RUN apk upgrade --no-cache && \
    apk add --no-cache \
      'busybox>=1.37.0-r32' \
      'busybox-binsh>=1.37.0-r32' \
      'libcrypto3>=3.5.10-r0' \
      'libssl3>=3.5.10-r0' \
      'ssl_client>=1.37.0-r32' \
      'zlib>=1.4-r0' && \
    addgroup -S proxygroup && adduser -S proxyuser -G proxygroup

USER proxyuser

COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /go/bin/aws-s3-reverse-proxy /proxy

ENTRYPOINT [ "/proxy/aws-s3-reverse-proxy" ]
