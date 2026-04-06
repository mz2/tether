# Multi-stage build for Elixir Loro sync server with Rustler NIF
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

# Copy dependency files first for caching
COPY mix.exs mix.lock* ./
RUN mix deps.get --only prod
RUN mix deps.compile

# Copy Rust NIF source
COPY native/ native/

# Copy Elixir source
COPY config/ config/
COPY lib/ lib/

# Compile the project (this also builds the NIF via Rustler)
RUN mix compile

# Build the release
RUN mix release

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
COPY --from=builder /app/_build/prod/rel/orbiter_sync ./

# Create data directory
RUN mkdir -p /app/data && chown -R appuser:appuser /app

USER appuser

EXPOSE 6420

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s \
  CMD wget -qO- http://localhost:6420/health || exit 1

CMD ["bin/orbiter_sync", "start"]
