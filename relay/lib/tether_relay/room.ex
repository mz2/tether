defmodule TetherRelay.Room do
  @moduledoc """
  Room GenServer — equivalent of the Rivet room actor.

  Each instance manages one collaboration room:
  - Holds the in-memory Loro document (via NIF resource)
  - Tracks WebSocket connections and per-client presence
  - Applies CRDT updates and broadcasts to peers
  - Debounced persistence to Postgres
  - Periodic snapshot compaction
  - Automatic shutdown after idle timeout
  """
  use GenServer

  require Logger

  alias TetherRelay.{LoroNif, Protocol, Protections, RateLimiter, Db}

  defstruct [
    :actor_id,
    :doc,
    :rate_limiter,
    :save_timer,
    :compaction_timer,
    connections: %{},
    next_client_id: 1,
    last_activity: 0,
    created_at: 0,
    save_count: 0,
    dirty: false
  ]

  # --- Public API ---

  def start_link(actor_id) do
    GenServer.start_link(__MODULE__, actor_id, name: via(actor_id))
  end

  def via(actor_id) do
    {:via, Registry, {TetherRelay.RoomRegistry, actor_id}}
  end

  @doc "Register a WebSocket process for this room. Returns {:ok, client_id} or {:error, reason}."
  def join(actor_id, ws_pid) do
    ensure_started(actor_id)
    GenServer.call(via(actor_id), {:join, ws_pid})
  end

  @doc "Unregister a WebSocket process."
  def leave(actor_id, ws_pid) do
    GenServer.cast(via(actor_id), {:leave, ws_pid})
  end

  @doc "Handle an incoming WebSocket message."
  def handle_ws_message(actor_id, ws_pid, message) do
    GenServer.cast(via(actor_id), {:ws_message, ws_pid, message})
  end

  @doc "Get or create a room, returning the actor_id."
  def ensure_started(actor_id) do
    case Registry.lookup(TetherRelay.RoomRegistry, actor_id) do
      [{_pid, _}] ->
        :ok

      [] ->
        case DynamicSupervisor.start_child(
               TetherRelay.RoomSupervisor,
               {__MODULE__, actor_id}
             ) do
          {:ok, _pid} -> :ok
          {:error, {:already_started, _pid}} -> :ok
          error -> error
        end
    end
  end

  # --- GenServer callbacks ---

  @impl true
  def init(actor_id) do
    Process.flag(:trap_exit, true)

    config = Protections.config()
    {:ok, rate_limiter} = RateLimiter.start_link(
      window_ms: config.rate_limit_window_ms,
      max_messages: config.rate_limit_max_messages
    )

    state = %__MODULE__{
      actor_id: actor_id,
      rate_limiter: rate_limiter
    }

    {:ok, state, {:continue, :load}}
  end

  @impl true
  def handle_continue(:load, state) do
    now = System.system_time(:millisecond)

    state =
      case Db.load_room(state.actor_id) do
        %{doc_snapshot: snapshot, last_activity: la, created_at: ca, save_count: sc}
        when not is_nil(snapshot) ->
          doc = LoroNif.new_doc()

          case LoroNif.import_update(doc, snapshot) do
            :ok ->
              %{state | doc: doc, last_activity: la, created_at: ca, save_count: sc}

            _ ->
              Logger.error("Failed to restore doc for room #{state.actor_id}, starting fresh")
              %{state | doc: LoroNif.new_doc(), last_activity: now, created_at: now}
          end

        %{last_activity: la, created_at: ca, save_count: sc} ->
          %{state | doc: LoroNif.new_doc(), last_activity: la, created_at: ca, save_count: sc}

        nil ->
          %{state | doc: LoroNif.new_doc(), last_activity: now, created_at: now}
      end

    # Schedule compaction
    compaction_ms = Protections.config().compaction_interval_ms

    state =
      if compaction_ms > 0 do
        ref = Process.send_after(self(), :compact_snapshot, compaction_ms)
        %{state | compaction_timer: ref}
      else
        state
      end

    {:noreply, state}
  end

  @impl true
  def handle_call({:join, ws_pid}, _from, state) do
    config = Protections.config()

    cond do
      Protections.check_room_expired(state.last_activity, config.room_ttl_ms) ->
        {:reply, {:error, :room_expired}, state}

      not Protections.check_connection_cap(map_size(state.connections), config.max_connections) ->
        {:reply, {:error, :room_full}, state}

      true ->
        Process.monitor(ws_pid)
        client_id = state.next_client_id
        conn = %{client_id: client_id, presence: nil}

        state = %{
          state
          | connections: Map.put(state.connections, ws_pid, conn),
            next_client_id: client_id + 1,
            last_activity: System.system_time(:millisecond)
        }

        # Send joined message
        joined = Protocol.create_ephemeral_message(%{"type" => "joined", "actor_id" => client_id})
        send(ws_pid, {:send_text, joined})

        # Send current document snapshot
        if state.doc do
          snapshot = LoroNif.export_snapshot(state.doc)
          send(ws_pid, {:send_binary, Protocol.create_loro_message(snapshot)})
        end

        # Broadcast participants to all
        broadcast_participants(state)

        {:reply, {:ok, client_id}, state}
    end
  end

  @impl true
  def handle_cast({:leave, ws_pid}, state) do
    state = do_leave(ws_pid, state)
    {:noreply, state}
  end

  def handle_cast({:ws_message, ws_pid, message}, state) do
    config = Protections.config()
    conn = Map.get(state.connections, ws_pid)

    cond do
      is_nil(conn) ->
        {:noreply, state}

      # Message size check
      match?({:error, _}, Protections.check_message_size(message, config.max_message_size)) ->
        {:error, size} = Protections.check_message_size(message, config.max_message_size)

        err =
          Protocol.create_ephemeral_message(%{
            "type" => "error",
            "code" => "message_too_large",
            "message" => "Message too large (#{size} bytes, max #{config.max_message_size})"
          })

        send(ws_pid, {:send_text, err})
        {:noreply, state}

      # Rate limit check
      not RateLimiter.track(state.rate_limiter, conn.client_id) ->
        err =
          Protocol.create_ephemeral_message(%{
            "type" => "error",
            "code" => "rate_limited",
            "message" => "Too many messages, slow down"
          })

        send(ws_pid, {:send_text, err})
        {:noreply, state}

      true ->
        state = handle_message(ws_pid, conn, message, state)
        {:noreply, state}
    end
  end

  @impl true
  def handle_info({:DOWN, _ref, :process, ws_pid, _reason}, state) do
    state = do_leave(ws_pid, state)
    {:noreply, state}
  end

  def handle_info(:compact_snapshot, state) do
    state =
      if state.doc do
        snapshot = LoroNif.export_snapshot(state.doc)
        fresh_doc = LoroNif.new_doc()

        case LoroNif.import_update(fresh_doc, snapshot) do
          :ok ->
            save_count = state.save_count + 1

            Db.save_room(
              state.actor_id,
              snapshot,
              state.last_activity,
              state.created_at,
              save_count
            )

            Logger.info("[room] Snapshot compacted (saveCount=#{save_count})")

            %{state | doc: fresh_doc, save_count: save_count, dirty: false}

          _ ->
            Logger.error("[room] Snapshot compaction failed")
            state
        end
      else
        state
      end

    # Reschedule
    compaction_ms = Protections.config().compaction_interval_ms

    state =
      if compaction_ms > 0 do
        ref = Process.send_after(self(), :compact_snapshot, compaction_ms)
        %{state | compaction_timer: ref}
      else
        state
      end

    {:noreply, state}
  end

  def handle_info(:debounced_save, state) do
    state = %{state | save_timer: nil}
    state = persist_snapshot(state)
    {:noreply, state}
  end

  def handle_info(_msg, state), do: {:noreply, state}

  @impl true
  def terminate(_reason, state) do
    flush_save(state)
    :ok
  end

  # --- Internal ---

  defp do_leave(ws_pid, state) do
    case Map.pop(state.connections, ws_pid) do
      {nil, _} ->
        state

      {conn, connections} ->
        RateLimiter.remove(state.rate_limiter, conn.client_id)
        state = %{state | connections: connections, last_activity: System.system_time(:millisecond)}
        flush_save(state)

        if map_size(connections) > 0 do
          broadcast_participants(state)
        end

        state
    end
  end

  defp handle_message(ws_pid, conn, message, state) do
    state = %{state | last_activity: System.system_time(:millisecond)}

    case Protocol.parse_message(message) do
      {:loro, data} ->
        if state.doc do
          case LoroNif.import_update(state.doc, data) do
            :ok ->
              broadcast_loro_update(state, ws_pid, data)
              schedule_save(state)

            _ ->
              Logger.error("Failed to apply Loro update")
              state
          end
        else
          state
        end

      {:ephemeral, %{"type" => "presence", "data" => presence_data}} ->
        conn = %{conn | presence: presence_data}
        state = %{state | connections: Map.put(state.connections, ws_pid, conn)}
        broadcast_participants(state)
        state

      {:ephemeral, data} ->
        broadcast_ephemeral(state, ws_pid, data)
        state

      {:unknown, raw} when is_binary(raw) ->
        case Jason.decode(raw) do
          {:ok, %{"type" => _} = json} ->
            broadcast_ephemeral(state, ws_pid, json)
            state

          _ ->
            state
        end

      _ ->
        state
    end
  end

  defp broadcast_loro_update(state, sender, data) do
    message = Protocol.create_loro_message(data)

    for {ws_pid, _conn} <- state.connections, ws_pid != sender do
      send(ws_pid, {:send_binary, message})
    end
  end

  defp broadcast_ephemeral(state, sender, data) do
    message = Protocol.create_ephemeral_message(data)

    for {ws_pid, _conn} <- state.connections, ws_pid != sender do
      send(ws_pid, {:send_text, message})
    end
  end

  defp broadcast_participants(state) do
    participants =
      Enum.map(state.connections, fn {_pid, conn} ->
        %{
          "actor_id" => conn.client_id,
          "avatar_hue" => presence_get(conn.presence, ["avatarHue"]) || 0,
          "avatar_shape" => presence_get(conn.presence, ["avatarShape"]) || 0,
          "is_self" => false
        }
      end)

    for {ws_pid, conn} <- state.connections do
      client_participants =
        Enum.map(participants, fn p ->
          %{p | "is_self" => p["actor_id"] == conn.client_id}
        end)

      msg =
        Protocol.create_ephemeral_message(%{
          "type" => "participantsChanged",
          "participants" => client_participants
        })

      send(ws_pid, {:send_text, msg})
    end
  end

  defp schedule_save(state) do
    state = %{state | dirty: true}

    if is_nil(state.save_timer) do
      debounce_ms = Application.get_env(:tether_relay, :save_debounce_ms, 2_000)
      ref = Process.send_after(self(), :debounced_save, debounce_ms)
      %{state | save_timer: ref}
    else
      state
    end
  end

  defp flush_save(state) do
    if state.save_timer do
      Process.cancel_timer(state.save_timer)
    end

    if state.dirty do
      persist_snapshot(%{state | save_timer: nil})
    else
      %{state | save_timer: nil}
    end
  end

  defp persist_snapshot(state) do
    if state.doc do
      snapshot = LoroNif.export_snapshot(state.doc)
      save_count = state.save_count + 1

      Db.save_room(
        state.actor_id,
        snapshot,
        state.last_activity,
        state.created_at,
        save_count
      )

      %{state | dirty: false, save_count: save_count}
    else
      %{state | dirty: false}
    end
  end

  defp presence_get(nil, _keys), do: nil
  defp presence_get(map, [key]) when is_map(map), do: Map.get(map, key)
  defp presence_get(map, [key | rest]) when is_map(map), do: presence_get(Map.get(map, key), rest)
  defp presence_get(_, _), do: nil
end
