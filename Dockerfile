# --- stage 1: build ---
# Full Go toolchain. Build stage compiles everything and is thrown away
FROM golang:1.27-bookworm as build

WORKDIR /src

# Copy module files and download dependencies.
# Caching Optimization: If the go.mod and go.sum files haven't changed, this step will be cached and won't need to be re-run.
COPY go.mod go.sum ./
RUN go mod download

# Copy rest of the source code and build the application.
COPY . .

# Build the two binaries AND the plugins in the SAME stage, with the SAME
# toolchain, so the plugins are guaranteed compatible with the worker that
# loads them.
RUN go build -o /out/coordinator ./cmd/coordinator && \
    go build -o /out/worker ./cmd/worker && \
    go build -buildmode=plugin -o /out/wc.so ./mrapps/wc.go && \
    go build -buildmode=plugin -o /out/crash.so ./mrapps/crash.go

# ---- Stage 2: runtime ----
# Debian-slim: smallest base that still has glibc + the dynamic linker, which
# Go plugins (.so files) need at runtime.
FROM debian:bookworm-slim

WORKDIR /app

# Copy ONLY the finished artifacts from the build stage. The Go toolchain,
# module cache, and source are all left behind — this is what keeps the image small.
COPY --from=build /out/coordinator /app/coordinator
COPY --from=build /out/worker /app/worker
COPY --from=build /out/wc.so /app/wc.so
COPY --from=build /out/crash.so /app/crash.so

# No default command on purpose: the caller MUST specify `coordinator` or`worker`.
ENTRYPOINT []
