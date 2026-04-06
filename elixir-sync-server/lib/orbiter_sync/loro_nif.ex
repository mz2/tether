defmodule OrbiterSync.LoroNif do
  @moduledoc """
  Thin wrapper delegating to the `Loro` package.

  Preserves the internal API used by `OrbiterSync.Room` while the actual
  NIF implementation lives in the standalone `loro_elixir` package.
  """

  defdelegate new_doc(), to: Loro, as: :new
  defdelegate import_update(doc, data), to: Loro, as: :import
  defdelegate export_snapshot(doc), to: Loro
end
