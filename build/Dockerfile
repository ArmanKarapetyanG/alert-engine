# Builds on the host's own platform and cross-compiles Go for the target, so an
# amd64 image comes out of an arm64 laptop without emulation.
FROM --platform=$BUILDPLATFORM golang:1.27.4-alpine AS build
RUN mkdir /user && \
    printf 'alerts:x:10001:10001:alerts:/:\n' > /user/passwd && \
    printf 'alerts:x:10001:\n' > /user/group
WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY app ./app
COPY cmd ./cmd
COPY internal ./internal
COPY migrations ./migrations
COPY web ./web
ARG TARGETOS TARGETARCH VERSION=development
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    export CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH && \
    ldflags="-s -w -X github.com/ArmanKarapetyanG/alert-engine/internal/buildinfo.Version=${VERSION}" && \
    go build -trimpath -ldflags="$ldflags" -o /app/alertd ./cmd/alertd && \
    go build -trimpath -ldflags="$ldflags" -o /app/loadgen ./cmd/loadgen

# scratch: no shell, no package manager. CA certificates are needed for wss://.
FROM scratch
COPY --from=build /user/group /user/passwd /etc/
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /usr/local/go/lib/time/zoneinfo.zip /usr/share/zoneinfo.zip
ENV ZONEINFO=/usr/share/zoneinfo.zip
COPY --from=build /app /app
COPY config/local.yaml /app/config/config.yaml
ENV CONFIG_PATH=/app/config/config.yaml HTTP_ADDRESS=:8080 DIAG_PORT=9203
USER alerts
EXPOSE 8080 9203
ENTRYPOINT ["/app/alertd"]
CMD ["serve"]
