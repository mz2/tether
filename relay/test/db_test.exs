defmodule TetherRelay.DbTest do
  use ExUnit.Case, async: false
  import Plug.Test
  alias TetherRelay.{Db, Router}

  @tag :tmp_dir
  test "relation fields survive reserved URI delimiters", %{tmp_dir: dir} do
    file = Path.join(dir, "database.json")

    data = %{
      host: "db.svc",
      port: 5433,
      database: "tether",
      username: "test",
      password: "p@ss:/#?%",
      tls: false
    }

    File.write!(file, Jason.encode!(data))
    opts = Db.file_options!(file)
    assert opts[:password] == data.password
    assert opts[:hostname] == data.host
    assert opts[:port] == data.port
    assert opts[:ssl] == false
    File.write!(file, Jason.encode!(%{data | tls: true}))
    assert Db.file_options!(file)[:ssl][:verify] == :verify_peer

    File.write!(file, Jason.encode!(Map.merge(data, %{tls: true, ca: "bad"})))
    assert_raise RuntimeError, ~r/Invalid PostgreSQL CA/, fn -> Db.file_options!(file) end
    File.write!(file, "malformed")
    assert_raise RuntimeError, ~r/invalid TETHER_DATABASE_FILE/, fn -> Db.file_options!(file) end
  end

  if Db.configured?(), do: @tag(skip: "requires a relay started without a database pool")

  test "a missing configured pool never looks like an empty room or a successful write" do
    refute Db.configured?()
    Application.put_env(:tether_relay, :database_file, "/missing")
    on_exit(fn -> Application.delete_env(:tether_relay, :database_file) end)
    assert Router.call(conn(:get, "/health"), []).status == 200
    assert Router.call(conn(:get, "/ready"), []).status == 503
    assert Db.load_room("missing") == {:error, :database_unavailable}
    assert Db.save_room("missing", <<>>, 1, 1, 1) == :error
  end
end
