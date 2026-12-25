defmodule TetherRelay.AuthorizationTest do
  use ExUnit.Case, async: false
  import Plug.Test
  import Plug.Conn

  alias TetherRelay.Router

  setup do
    key = :crypto.strong_rand_bytes(32) |> Base.url_encode64()
    original = Application.fetch_env(:tether_relay, :token_sha256)
    Application.put_env(:tether_relay, :token_sha256, :crypto.hash(:sha256, key))

    on_exit(fn ->
      case original do
        :error -> Application.delete_env(:tether_relay, :token_sha256)
        {:ok, hash} -> Application.put_env(:tether_relay, :token_sha256, hash)
      end
    end)

    %{key: key}
  end

  test "health and readiness are anonymous", %{key: key} do
    assert Router.call(conn(:get, "/health"), []).status == 200
    assert Router.call(conn(:get, "/ready"), []).status == 200
    body = Jason.encode!(%{name: "room", key: Jason.encode!(["auth-check"])})
    request = conn(:put, "/actors", body)
    assert Router.call(request, []).status == 401

    assert Router.call(put_req_header(request, "authorization", "Bearer invalid"), []).status ==
             401

    response = Router.call(put_req_header(request, "authorization", "Bearer " <> key), [])
    assert response.status == 200
    assert Plug.Conn.get_req_header(response, "authorization") == []
    id = Jason.decode!(response.resp_body)["actor"]["actor_id"]

    for suffix <- ["", "/"] do
      socket = conn(:get, "/gateway/#{id}/websocket#{suffix}")
      assert Router.call(socket, []).status == 401

      assert Router.call(put_req_header(socket, "authorization", "Bearer invalid"), []).status ==
               401
    end
  end

  test "empty or malformed credential settings fail closed at startup" do
    path = Path.expand("../config/runtime.exs", __DIR__)
    old = System.get_env("TETHER_TOKEN_SHA256")

    on_exit(fn ->
      if old,
        do: System.put_env("TETHER_TOKEN_SHA256", old),
        else: System.delete_env("TETHER_TOKEN_SHA256")
    end)

    for value <- ["", "aa", String.duplicate("z", 64)] do
      System.put_env("TETHER_TOKEN_SHA256", value)
      assert_raise RuntimeError, ~r/TETHER_TOKEN_SHA256/, fn -> Config.Reader.read!(path) end
    end
  end
end
