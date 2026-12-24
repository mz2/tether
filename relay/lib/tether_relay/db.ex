defmodule TetherRelay.Db do
  @moduledoc """
  PostgreSQL persistence layer for room state.

  Stores Loro document snapshots and room metadata, keyed by actor ID.
  Gracefully degrades to no-ops when not configured.
  """
  use GenServer

  require Logger

  def start_link(database_url) do
    GenServer.start_link(__MODULE__, database_url, name: __MODULE__)
  end

  @doc "Whether Postgres persistence is available."
  def available? do
    Process.whereis(__MODULE__) != nil
  end

  @doc "Load room state from Postgres. Returns nil if not found."
  def load_room(actor_id) do
    if available?() do
      GenServer.call(__MODULE__, {:load_room, actor_id})
    else
      nil
    end
  end

  @doc "Upsert room state to Postgres. Fire-and-forget."
  def save_room(actor_id, snapshot, last_activity, created_at, save_count) do
    if available?() do
      GenServer.cast(__MODULE__, {:save_room, actor_id, snapshot, last_activity, created_at, save_count})
    end
  end

  # --- GenServer callbacks ---

  @impl true
  def init(database_url) do
    case Postgrex.start_link(
           hostname: parse_host(database_url),
           port: parse_port(database_url),
           username: parse_user(database_url),
           password: parse_password(database_url),
           database: parse_database(database_url),
           pool_size: 10,
           queue_target: 5_000
         ) do
      {:ok, conn} ->
        ensure_schema(conn)
        Logger.info("Postgres connection established")
        {:ok, %{conn: conn}}

      {:error, reason} ->
        Logger.error("Failed to connect to Postgres: #{inspect(reason)}")
        :ignore
    end
  end

  @impl true
  def handle_call({:load_room, actor_id}, _from, %{conn: conn} = state) do
    result =
      case Postgrex.query(
             conn,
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

        {:error, reason} ->
          Logger.error("Failed to load room #{actor_id}: #{inspect(reason)}")
          nil
      end

    {:reply, result, state}
  end

  @impl true
  def handle_cast({:save_room, actor_id, snapshot, last_activity, created_at, save_count}, %{conn: conn} = state) do
    case Postgrex.query(
           conn,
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
      {:error, reason} -> Logger.error("Failed to save room #{actor_id}: #{inspect(reason)}")
    end

    {:noreply, state}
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
