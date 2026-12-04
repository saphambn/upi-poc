# Image chung cho mọi dịch vụ upi-poc-sim: mọi binary trong /usr/local/bin, chọn bằng entrypoint.
# Build bằng BuildKit (docker-buildx): cache module và build Go giữa các lần build.
ARG GO_IMAGE=golang:1.26-alpine
ARG RUNTIME_IMAGE=alpine:3.21

FROM ${GO_IMAGE} AS src
WORKDIR /src
ENV CGO_ENABLED=0 GOOS=linux GOARCH=amd64 GOFLAGS=-trimpath
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY cmd/ ./cmd/
COPY internal/ ./internal/

# Chỉ build khi gọi --target test: go vet + unit test (-short bỏ qua Testcontainers)
FROM src AS test
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    go vet ./... && go test -short -count=1 ./...

FROM src AS builder
ARG BINARIES="pu-service bank-sim lag-probe loadgen-agent urcs-sim ctl"
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    set -e; for b in ${BINARIES}; do go build -ldflags="-s -w" -o /out/$b ./cmd/$b; done

FROM ${RUNTIME_IMAGE}
RUN apk add --no-cache ca-certificates wget tzdata \
    && addgroup -g 10001 -S app && adduser -u 10001 -S app -G app
COPY --from=builder /out/ /usr/local/bin/
USER 10001:10001
