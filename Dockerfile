FROM golang:1.27.5-trixie AS build

WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal

# Build cgo against glibc on the target architecture, matching the runtime.
RUN CGO_ENABLED=1 go build -o /go/bin/aws-s3-reverse-proxy ./cmd/aws-s3-reverse-proxy

FROM debian:trixie-slim@sha256:8aa5a7bf5a1955bddbe7d74fcdd0b91ab30e74362a8b73af672b0481b35b44a0

WORKDIR /proxy

# Refresh runtime packages and keep the IDs used by existing cache volumes.
RUN apt-get update && \
    apt-get upgrade -y && \
    apt-get install -y --no-install-recommends ca-certificates && \
    rm -rf /var/lib/apt/lists/* && \
    groupadd --system --gid 102 proxygroup && \
    useradd --system --uid 101 --gid proxygroup --no-create-home --shell /usr/sbin/nologin proxyuser

USER proxyuser

COPY --from=build /go/bin/aws-s3-reverse-proxy /proxy

ENTRYPOINT [ "/proxy/aws-s3-reverse-proxy" ]
