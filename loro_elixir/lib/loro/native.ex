defmodule Loro.Native do
  @moduledoc false

  # Rustler NIF bridge. All public API goes through `Loro` —
  # this module is an implementation detail.
  use Rustler, otp_app: :loro, crate: "loro_nif"

  def new_doc, do: :erlang.nif_error(:nif_not_loaded)
  def doc_import(_doc, _data), do: :erlang.nif_error(:nif_not_loaded)
  def doc_export_snapshot(_doc), do: :erlang.nif_error(:nif_not_loaded)
  def doc_export_updates(_doc), do: :erlang.nif_error(:nif_not_loaded)

  def text_insert(_doc, _container, _pos, _text), do: :erlang.nif_error(:nif_not_loaded)
  def text_delete(_doc, _container, _pos, _len), do: :erlang.nif_error(:nif_not_loaded)
  def text_value(_doc, _container), do: :erlang.nif_error(:nif_not_loaded)

  def map_insert(_doc, _container, _key, _value_json), do: :erlang.nif_error(:nif_not_loaded)
  def map_get(_doc, _container, _key), do: :erlang.nif_error(:nif_not_loaded)
  def map_delete(_doc, _container, _key), do: :erlang.nif_error(:nif_not_loaded)
end
