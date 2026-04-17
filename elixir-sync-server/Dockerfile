# Multi-stage build for Elixir Loro sync server with Rustler NIF
#
# Build context must be the repository root so that both
# elixir-sync-server/ and loro_elixir/ are available.
#
#   docker build -f elixir-sync-server/Dockerfile -t orbiter-sync .
#
# Stage 1: Build the Rust NIF and Elixir release
# Stage 2: Slim runtime image

# --- Build stage ---
FROM hexpm/elixir:1.17.3-erlang-27.2-debian-bookworm-20241016 AS builder

# Install build dependencies (Rust + C compiler for NIF)
RUN apt-get update && apt-get install -y \
    curl \
    build-essential \
    git \
    && rm -rf /var/lib/apt/lists/*

# Install Rust
RUN curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y
ENV PATH="/root/.cargo/bin:${PATH}"

WORKDIR /app

# Install hex + rebar
RUN mix local.hex --force && mix local.rebar --force

ENV MIX_ENV=prod

# Copy loro_elixir (NIF dependency) first for caching
COPY loro_elixir/ loro_elixir/
RUN cd loro_elixir && mix deps.get --only prod && mix deps.compile

# Copy sync server dependency files for caching
COPY elixir-sync-server/mix.exs elixir-sync-server/mix.lock* elixir-sync-server/
RUN cd elixir-sync-server && mix deps.get --only prod && mix deps.compile

# Copy sync server source
COPY elixir-sync-server/config/ elixir-sync-server/config/
COPY elixir-sync-server/lib/ elixir-sync-server/lib/

# Compile the project (this also builds the NIF via Rustler)
RUN cd elixir-sync-server && mix compile

# Build the release
RUN cd elixir-sync-server && mix release

# --- Runtime stage ---
FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y \
    libstdc++6 \
    openssl \
    libncurses5 \
    locales \
    ca-certificates \
    wget \
    && rm -rf /var/lib/apt/lists/*

# Set the locale
RUN sed -i '/en_US.UTF-8/s/^# //g' /etc/locale.gen && locale-gen
ENV LANG=en_US.UTF-8
ENV LANGUAGE=en_US:en
ENV LC_ALL=en_US.UTF-8

WORKDIR /app

# Create non-root user
RUN groupadd -g 1001 appuser && \
    useradd -u 1001 -g appuser -s /bin/sh appuser

# Copy the release from builder
COPY --from=builder /app/elixir-sync-server/_build/prod/rel/orbiter_sync ./

# Create data directory
RUN mkdir -p /app/data && chown -R appuser:appuser /app

USER appuser

EXPOSE 6420

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s \
  CMD wget -qO- http://localhost:6420/health || exit 1

CMD ["bin/orbiter_sync", "start"]
