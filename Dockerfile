FROM golang:1.27.5-trixie AS build

WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal

# Build cgo against glibc on the target architecture, matching the runtime.
RUN CGO_ENABLED=1 go build -o /go/bin/aws-s3-reverse-proxy ./cmd/aws-s3-reverse-proxy

FROM gcr.io/distroless/base-nossl-debian13:nonroot@sha256:a6d287ece9070d33e24682f426e24c95f3ee30ca5a5ffc0826d6be87aba0441b

WORKDIR /proxy

# Keep the numeric IDs used by existing cache volumes.
USER 101:102

COPY --from=build /go/bin/aws-s3-reverse-proxy /proxy

ENTRYPOINT [ "/proxy/aws-s3-reverse-proxy" ]
