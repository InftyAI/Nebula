# Build the dashboard binary, frontend embedded.
#
# THE BUILD CONTEXT IS THE REPO ROOT, as for every component (see components/README.md):
#
#     docker build -f components/dashboard/Dockerfile .
#
# The frontend is built for the build platform only: its output is static files, the same bytes
# for every target architecture.
FROM --platform=${BUILDPLATFORM} node:22-alpine AS web
WORKDIR /workspace/web
COPY components/dashboard/web/package.json components/dashboard/web/package-lock.json ./
RUN --mount=type=cache,target=/root/.npm npm ci
COPY components/dashboard/web/ ./
RUN npm run build

FROM --platform=${BUILDPLATFORM} golang:1.25 AS builder
ARG TARGETOS
ARG TARGETARCH

WORKDIR /workspace
COPY go.mod go.mod
COPY go.sum go.sum
COPY api/ api/
# The catalog's prices ship in the binary: the Providers page reads pkg/provider/catalog.
COPY pkg/ pkg/

WORKDIR /workspace/components/dashboard
COPY components/dashboard/go.mod go.mod
COPY components/dashboard/go.sum go.sum
RUN --mount=type=cache,target=/go/pkg/mod go mod download

COPY components/dashboard/cmd/ cmd/
COPY components/dashboard/internal/ internal/
COPY --from=web /workspace/internal/web/dist/ internal/web/dist/

RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build,id=gobuild-${TARGETARCH} \
    CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH} \
    go build -o dashboard ./cmd

FROM gcr.io/distroless/static:nonroot
WORKDIR /
COPY --from=builder /workspace/components/dashboard/dashboard .
USER 65532:65532

ENTRYPOINT ["/dashboard"]
