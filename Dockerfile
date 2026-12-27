# syntax=docker/dockerfile:1

FROM ubuntu:24.04 AS blood-builder
ARG DEBIAN_FRONTEND=noninteractive
ARG BLOOD_VERSION=0.0.22

RUN apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates curl clang lld libc6-dev linux-libc-dev \
    && rm -rf /var/lib/apt/lists/*

RUN mkdir -p /opt/blood /out && \
    curl -fsSL "https://github.com/anomalyco/blood/releases/download/v${BLOOD_VERSION}/blood-${BLOOD_VERSION}-linux-x86_64.tar.gz" \
      | tar -xzf - -C /opt/blood && \
    ln -s /opt/blood/blood /usr/local/bin/blood

WORKDIR /src
COPY workspace.blood ./
COPY engine/ engine/

RUN blood check && \
    blood build ichor_engine.main --release -o /out/ichor-engine

FROM --platform=$BUILDPLATFORM golang:1.25-bookworm AS go-builder
ARG TARGETOS=linux
ARG TARGETARCH=amd64

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

COPY cmd/ cmd/
COPY pkg/ pkg/

RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath -ldflags="-s -w" -o /out/ichor-csi ./cmd/ichor-csi && \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath -ldflags="-s -w" -o /out/ichorctl ./cmd/ichorctl

FROM ubuntu:24.04 AS runtime
ARG DEBIAN_FRONTEND=noninteractive

LABEL org.opencontainers.image.source="https://github.com/janpuc/ichor"
LABEL org.opencontainers.image.description="Crash-isolated Kubernetes CSI block storage engine in Blood on Linux ublk and io_uring"
LABEL org.opencontainers.image.licenses="Apache-2.0"

RUN apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates e2fsprogs xfsprogs util-linux mount libzstd1 \
    && rm -rf /var/lib/apt/lists/*

COPY --from=blood-builder /out/ichor-engine /usr/local/bin/ichor-engine
COPY --from=go-builder /out/ichor-csi /usr/local/bin/ichor-csi
COPY --from=go-builder /out/ichorctl /usr/local/bin/ichorctl

ENTRYPOINT ["/usr/local/bin/ichor-engine"]
