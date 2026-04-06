defmodule Loro do
  @moduledoc """
  Elixir bindings for the [Loro](https://loro.dev) CRDT library.

  Loro is a high-performance Conflict-free Replicated Data Type (CRDT) library
  for building local-first and collaborative applications.

  ## Quick start

      doc = Loro.new()
      :ok = Loro.text_insert(doc, "notes", 0, "Hello!")
      "Hello!" = Loro.text_value(doc, "notes")

      snapshot = Loro.export_snapshot(doc)
      doc2 = Loro.new()
      :ok = Loro.import(doc2, snapshot)

  ## Document operations

  - `new/0` — create a new empty document
  - `import/2` — import a binary update or snapshot
  - `export_snapshot/1` — export a compact snapshot
  - `export_updates/1` — export all updates (full history)

  ## Text container

  - `text_insert/4` — insert text at position
  - `text_delete/4` — delete characters at position
  - `text_value/2` — read current text value

  ## Map container

  - `map_insert/4` — insert a key-value pair
  - `map_get/3` — get value by key
  - `map_delete/3` — delete a key
  """

  alias Loro.Native

  @type doc :: reference()

  @doc """
  Create a new, empty Loro document.

  Returns an opaque reference to the underlying CRDT document.
  """
  @spec new() :: doc()
  def new, do: Native.new_doc()

  @doc """
  Import binary data (update or snapshot) into the document.

  Accepts output from `export_snapshot/1` or `export_updates/1`, including
  data exported from other Loro implementations (JavaScript, Rust, etc.).
  """
  @spec import(doc(), binary()) :: :ok
  def import(doc, data) when is_binary(data), do: Native.doc_import(doc, data)

  @doc """
  Export the document as a compact binary snapshot.

  A snapshot contains the current state but not the full operation history.
  Snapshots are smaller than updates and suitable for persistence.
  """
  @spec export_snapshot(doc()) :: binary()
  def export_snapshot(doc), do: Native.doc_export_snapshot(doc)

  @doc """
  Export all updates (full operation history) as binary.

  Updates preserve the full history and can be used for incremental sync
  between documents.
  """
  @spec export_updates(doc()) :: binary()
  def export_updates(doc), do: Native.doc_export_updates(doc)

  # ── Text container ──────────────────────────────────────────────────────

  @doc """
  Insert `text` at `pos` in the named text container.

  Creates the container if it doesn't exist yet.

      doc = Loro.new()
      :ok = Loro.text_insert(doc, "title", 0, "Hello")
  """
  @spec text_insert(doc(), String.t(), non_neg_integer(), String.t()) :: :ok
  def text_insert(doc, container_name, pos, text) do
    Native.text_insert(doc, container_name, pos, text)
  end

  @doc """
  Delete `len` characters starting at `pos` from the named text container.
  """
  @spec text_delete(doc(), String.t(), non_neg_integer(), non_neg_integer()) :: :ok
  def text_delete(doc, container_name, pos, len) do
    Native.text_delete(doc, container_name, pos, len)
  end

  @doc """
  Read the current value of the named text container.

  Returns an empty string if the container doesn't exist or is empty.
  """
  @spec text_value(doc(), String.t()) :: String.t()
  def text_value(doc, container_name) do
    Native.text_value(doc, container_name)
  end

  # ── Map container ───────────────────────────────────────────────────────

  @doc """
  Insert a key-value pair into the named map container.

  Values are serialized through JSON; supported types are strings, numbers,
  booleans, and nil.

      doc = Loro.new()
      :ok = Loro.map_insert(doc, "settings", "volume", 0.8)
      :ok = Loro.map_insert(doc, "settings", "name", "Alice")
  """
  @spec map_insert(doc(), String.t(), String.t(), term()) :: :ok
  def map_insert(doc, container_name, key, value) do
    Native.map_insert(doc, container_name, key, Jason.encode!(value))
  end

  @doc """
  Get the value for `key` from the named map container.

  Returns `nil` if the key doesn't exist. Values are deserialized from JSON.
  """
  @spec map_get(doc(), String.t(), String.t()) :: term() | nil
  def map_get(doc, container_name, key) do
    case Native.map_get(doc, container_name, key) do
      nil -> nil
      json when is_binary(json) -> Jason.decode!(json)
    end
  end

  @doc """
  Delete `key` from the named map container.
  """
  @spec map_delete(doc(), String.t(), String.t()) :: :ok
  def map_delete(doc, container_name, key) do
    Native.map_delete(doc, container_name, key)
  end
end
