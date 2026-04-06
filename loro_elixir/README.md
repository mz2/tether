# Loro

[![Hex.pm](https://img.shields.io/hexpm/v/loro.svg)](https://hex.pm/packages/loro)

Elixir bindings for the [Loro](https://loro.dev) CRDT library, powered by
[Rustler](https://github.com/rusterlium/rustler) NIFs.

Loro is a high-performance Conflict-free Replicated Data Type (CRDT) library
that makes building local-first and collaborative applications easy.

## Installation

Add `loro` to your list of dependencies in `mix.exs`:

```elixir
def deps do
  [
    {:loro, "~> 0.1.0"}
  ]
end
```

You need a working Rust toolchain (stable) for the NIF compilation.
Install via [rustup](https://rustup.rs/) if you don't have one.

## Usage

### Basic document operations

```elixir
# Create a new document
doc = Loro.new()

# Export a snapshot
snapshot = Loro.export_snapshot(doc)

# Import a snapshot or update into another document
doc2 = Loro.new()
:ok = Loro.import(doc2, snapshot)
```

### Text container

```elixir
doc = Loro.new()
:ok = Loro.text_insert(doc, "my-text", 0, "Hello, ")
:ok = Loro.text_insert(doc, "my-text", 7, "world!")
"Hello, world!" = Loro.text_value(doc, "my-text")
```

### Map container

```elixir
doc = Loro.new()
:ok = Loro.map_insert(doc, "my-map", "name", "Alice")
:ok = Loro.map_insert(doc, "my-map", "score", 42)
"Alice" = Loro.map_get(doc, "my-map", "name")
```

### Syncing two documents

```elixir
doc_a = Loro.new()
doc_b = Loro.new()

:ok = Loro.text_insert(doc_a, "notes", 0, "Hello")
:ok = Loro.text_insert(doc_b, "notes", 0, "World")

# Export updates from each
updates_a = Loro.export_updates(doc_a)
updates_b = Loro.export_updates(doc_b)

# Import into the other
:ok = Loro.import(doc_a, updates_b)
:ok = Loro.import(doc_b, updates_a)

# Both documents now have the same merged state
Loro.text_value(doc_a, "notes") == Loro.text_value(doc_b, "notes")
```

## Requirements

- Elixir ~> 1.16
- Erlang/OTP 26+
- Rust stable (latest)

## License

MIT — see [LICENSE](LICENSE) for details.
