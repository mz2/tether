defmodule OrbiterSync.RouterTest do
  use ExUnit.Case, async: true
  use Plug.Test

  alias OrbiterSync.Router

  describe "GET /health" do
    test "returns 200 with status ok and rivetkit-compatible marker" do
      conn = conn(:get, "/health")
      conn = Router.call(conn, Router.init([]))

      assert conn.status == 200
      assert {:ok, body} = Jason.decode(conn.resp_body)
      assert body["status"] == "ok"
      assert String.contains?(conn.resp_body, "rivetkit")
    end
  end

  describe "PUT /actors" do
    test "resolves room actor" do
      conn =
        conn(:put, "/actors", Jason.encode!(%{
          "name" => "room",
          "key" => Jason.encode!(["test-room"]),
          "runner_name_selector" => "",
          "crash_policy" => "sleep"
        }))
        |> put_req_header("content-type", "application/json")

      conn = Router.call(conn, Router.init([]))

      assert conn.status == 200
      assert {:ok, body} = Jason.decode(conn.resp_body)
      assert body["actor"]["actor_id"]
      assert body["actor"]["name"] == "room"
    end

    test "returns same actor_id for same room" do
      body = Jason.encode!(%{
        "name" => "room",
        "key" => Jason.encode!(["stable-room"]),
        "runner_name_selector" => "",
        "crash_policy" => "sleep"
      })

      conn1 =
        conn(:put, "/actors", body)
        |> put_req_header("content-type", "application/json")
        |> Router.call(Router.init([]))

      conn2 =
        conn(:put, "/actors", body)
        |> put_req_header("content-type", "application/json")
        |> Router.call(Router.init([]))

      {:ok, body1} = Jason.decode(conn1.resp_body)
      {:ok, body2} = Jason.decode(conn2.resp_body)

      assert body1["actor"]["actor_id"] == body2["actor"]["actor_id"]
    end

    test "returns different actor_ids for different rooms" do
      make_conn = fn room_name ->
        conn(:put, "/actors", Jason.encode!(%{
          "name" => "room",
          "key" => Jason.encode!([room_name])
        }))
        |> put_req_header("content-type", "application/json")
        |> Router.call(Router.init([]))
      end

      conn1 = make_conn.("room-alpha")
      conn2 = make_conn.("room-beta")

      {:ok, body1} = Jason.decode(conn1.resp_body)
      {:ok, body2} = Jason.decode(conn2.resp_body)

      assert body1["actor"]["actor_id"] != body2["actor"]["actor_id"]
    end

    test "returns 400 for invalid body" do
      conn =
        conn(:put, "/actors", "not json")
        |> put_req_header("content-type", "application/json")
        |> Router.call(Router.init([]))

      assert conn.status == 400
    end
  end

  describe "catch-all" do
    test "returns 404 for unknown routes" do
      conn = conn(:get, "/unknown")
      conn = Router.call(conn, Router.init([]))

      assert conn.status == 404
    end
  end
end
