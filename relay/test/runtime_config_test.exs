defmodule TetherRelay.RuntimeConfigTest do
  use ExUnit.Case, async: false

  test "a bad private bind address fails instead of falling back to all interfaces" do
    original = System.get_env("BIND_IP")

    on_exit(fn ->
      if original, do: System.put_env("BIND_IP", original), else: System.delete_env("BIND_IP")
    end)

    path = Path.expand("../config/runtime.exs", __DIR__)
    System.put_env("BIND_IP", "127.0.0.1")
    assert Config.Reader.read!(path)[:tether_relay][:bind_ip] == {127, 0, 0, 1}
    System.put_env("BIND_IP", "127.0.0.999")
    assert_raise RuntimeError, ~r/BIND_IP/, fn -> Config.Reader.read!(path) end
  end
end
