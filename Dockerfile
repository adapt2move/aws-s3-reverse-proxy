FROM golang:1.27.4-alpine AS build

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

# The stable APK repository can ship security fixes before the base tag is rebuilt.
# Use minimum versions because Alpine replaces older APK revisions in the repository.
RUN apk add --no-cache --upgrade \
      'libcrypto3>=3.5.10-r0' \
      'libssl3>=3.5.10-r0' \
      'zlib>=1.4-r0' && \
    addgroup -S proxygroup && adduser -S proxyuser -G proxygroup

USER proxyuser

COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /go/bin/aws-s3-reverse-proxy /proxy

ENTRYPOINT [ "/proxy/aws-s3-reverse-proxy" ]
