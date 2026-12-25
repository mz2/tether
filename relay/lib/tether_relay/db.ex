defmodule TetherRelay.Db do
  @moduledoc """
  PostgreSQL persistence layer for room state.

  Stores Loro document snapshots and room metadata, keyed by actor ID.
  Gracefully degrades to no-ops when not configured.
  """
  use GenServer

  require Logger

  @pool TetherRelay.Db.Pool

  @doc "Whether the relay is configured to persist snapshots."
  def configured? do
    Application.get_env(:tether_relay, :database_file) != nil or
      Application.get_env(:tether_relay, :database_url) not in [nil, ""]
  end

  def start_link([]), do: GenServer.start_link(__MODULE__, [], name: __MODULE__)

  @impl true
  def init([]) do
    opts =
      case Application.get_env(:tether_relay, :database_file) do
        nil -> url_options(Application.fetch_env!(:tether_relay, :database_url))
        path -> file_options!(path)
      end

    # Keep credentials out of the supervisor child spec and server state.
    {:ok, conn} = Postgrex.start_link(opts ++ [name: @pool, pool_size: 10, queue_target: 5_000])
    ensure_schema(conn)
    Logger.info("Postgres connection established")
    {:ok, %{}}
  end

  @doc "Check the database independently from the relay's liveness."
  def ready? do
    not configured?() or
      match?({:ok, _}, query("SELECT 1 FROM rooms LIMIT 0", [], 2_000))
  end

  @doc "Load a stored room. A failed read must never become a new, empty room."
  def load_room(actor_id) do
    if configured?() do
      case query(
             "SELECT doc_snapshot, last_activity, created_at, save_count FROM rooms WHERE actor_id = $1",
             [actor_id]
           ) do
        {:ok, %{rows: [[doc_snapshot, last_activity, created_at, save_count]]}} ->
          %{
            doc_snapshot: doc_snapshot,
            last_activity: last_activity,
            created_at: created_at,
            save_count: save_count
          }

        {:ok, %{rows: []}} ->
          nil

        {:error, _} ->
          {:error, :database_unavailable}
      end
    end
  end

  @doc "Upsert a snapshot and report failures so the room can retry."
  def save_room(actor_id, snapshot, last_activity, created_at, save_count) do
    if configured?() do
      case query(
             """
             INSERT INTO rooms (actor_id, doc_snapshot, last_activity, created_at, save_count, updated_at)
             VALUES ($1, $2, $3, $4, $5, NOW())
             ON CONFLICT (actor_id) DO UPDATE SET
               doc_snapshot  = EXCLUDED.doc_snapshot,
               last_activity = EXCLUDED.last_activity,
               save_count    = EXCLUDED.save_count,
               updated_at    = NOW()
             """,
             [actor_id, snapshot, last_activity, created_at, save_count]
           ) do
        {:ok, _} -> :ok
        {:error, _} -> :error
      end
    else
      :ok
    end
  end

  defp query(sql, params, timeout \\ 5_000) do
    Postgrex.query(@pool, sql, params, timeout: timeout)
  rescue
    DBConnection.ConnectionError -> {:error, :database_unavailable}
  catch
    :exit, _ -> {:error, :database_unavailable}
  end

  # Relation credentials can contain URL delimiters. Read the structured file
  # directly instead of round-tripping it through a URI or the environment.
  @doc false
  def file_options!(path) do
    with {:ok, bytes} <- File.read(path),
         {:ok,
          %{
            "host" => host,
            "port" => port,
            "username" => user,
            "password" => password,
            "database" => db,
            "tls" => tls
          } = data} <- Jason.decode(bytes),
         true <- Enum.all?([host, user, password, db], &(is_binary(&1) and &1 != "")),
         true <- is_integer(port) and port in 1..65535 and is_boolean(tls) do
      ssl = if tls, do: tls_options(data["ca"]), else: false
      [hostname: host, port: port, username: user, password: password, database: db, ssl: ssl]
    else
      _ -> raise "Missing or invalid TETHER_DATABASE_FILE"
    end
  end

  defp tls_options(nil), do: [verify: :verify_peer, cacerts: :public_key.cacerts_get()]

  defp tls_options(pem) do
    certificates = for {:Certificate, der, _} <- :public_key.pem_decode(pem), do: der
    if certificates == [], do: raise("No PostgreSQL CA certificates")
    [verify: :verify_peer, cacerts: certificates]
  rescue
    _ -> raise "Invalid PostgreSQL CA in TETHER_DATABASE_FILE"
  end

  defp url_options(url) do
    [
      hostname: parse_host(url),
      port: parse_port(url),
      username: parse_user(url),
      password: parse_password(url),
      database: parse_database(url)
    ]
  end

  # --- Schema ---

  defp ensure_schema(conn) do
    Postgrex.query!(
      conn,
      """
      CREATE TABLE IF NOT EXISTS rooms (
        actor_id     TEXT PRIMARY KEY,
        doc_snapshot BYTEA,
        last_activity BIGINT NOT NULL DEFAULT (EXTRACT(EPOCH FROM NOW()) * 1000)::BIGINT,
        created_at   BIGINT NOT NULL DEFAULT (EXTRACT(EPOCH FROM NOW()) * 1000)::BIGINT,
        save_count   INTEGER NOT NULL DEFAULT 0,
        updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )
      """,
      []
    )
  end

  # --- URL parsing helpers ---

  defp parse_host(url), do: URI.parse(url).host || "localhost"
  defp parse_port(url), do: URI.parse(url).port || 5432

  defp parse_user(url) do
    case URI.parse(url).userinfo do
      nil -> "postgres"
      info -> info |> String.split(":") |> List.first()
    end
  end

  defp parse_password(url) do
    case URI.parse(url).userinfo do
      nil -> nil
      info -> info |> String.split(":") |> Enum.at(1)
    end
  end

  defp parse_database(url) do
    case URI.parse(url).path do
      nil -> "tether_relay"
      "/" <> db -> db
      db -> db
    end
  end
end
