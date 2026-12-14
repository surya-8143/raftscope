# RaftScope in one image: the dashboard is built with Node, embedded into the
# Go binary, and the binary runs on a minimal base image.
#
#   docker build -f deploy/Dockerfile -t raftscope .
#   docker run --rm -p 8080:8080 raftscope            # 5 nodes + dashboard
#
# The default command runs `raftscope cluster`: five node processes and the
# gateway inside one container, with the dashboard on port 8080. Data and
# session recordings live in /data (a volume in deploy/docker-compose.yml).

# 1. The web UI.
FROM node:22-alpine AS web
WORKDIR /src/web
COPY web/package.json web/package-lock.json ./
RUN npm ci
COPY web/ ./
RUN npm run build

# 2. The binary, with the UI embedded.
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN find internal/gateway/ui/dist -mindepth 1 ! -name .gitkeep -exec rm -rf {} + \
    && mkdir -p /out/data
COPY --from=web /src/web/dist/ internal/gateway/ui/dist/
ARG VERSION=dev
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" \
    -o /out/raftscope ./cmd/raftscope

# 3. The runtime: a static binary on distroless, as a non-root user.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/raftscope /raftscope
COPY --from=build --chown=65532:65532 /out/data /data
WORKDIR /data
EXPOSE 8080
VOLUME ["/data"]
ENTRYPOINT ["/raftscope"]
CMD ["cluster", "--nodes", "5", "--http", "0.0.0.0:8080", \
     "--data-dir", "/data/cluster", "--recordings", "/data/recordings"]
