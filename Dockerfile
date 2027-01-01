# Build stage: the project has no third-party Go modules (standard library only),
# so the build needs nothing but the Go toolchain and the source tree.
FROM golang:1.26-alpine AS build

WORKDIR /src

ENV CGO_ENABLED=0 \
    GOOS=linux

COPY go.mod ./
COPY cmd ./cmd
COPY internal ./internal

RUN go build -trimpath -ldflags="-s -w" -o /out/api ./cmd/api

# Runtime stage: a static binary on a minimal non-root Alpine image. No shell
# tooling is installed on purpose; the compose healthcheck uses busybox wget.
FROM alpine:3.20 AS runtime

RUN addgroup -S -g 10001 app \
    && adduser -S -u 10001 -G app -H -s /sbin/nologin app

COPY --from=build /out/api /usr/local/bin/api

USER 10001:10001

EXPOSE 8080

ENTRYPOINT ["/usr/local/bin/api"]
