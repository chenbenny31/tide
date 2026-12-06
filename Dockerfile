# One image for every TIDE process. Each container picks its binary with the
# compose `command` (or the tidectl script on EC2):
#   scheduler | agent | gateway | replay | fakegw | ...
# Builds every main package under ./cmd, so new commands need no Dockerfile change.
FROM golang:1.22-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/...

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl python3 \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/ /usr/local/bin/
# Relative paths in the config (bench.trace_window = data/window.csv) resolve here.
WORKDIR /opt/tide
COPY config/ config/
COPY data/ data/
COPY scripts/ scripts/
COPY analysis/ analysis/
