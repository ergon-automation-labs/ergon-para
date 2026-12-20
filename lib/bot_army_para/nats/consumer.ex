defmodule BotArmyPara.NATS.Consumer do
  @moduledoc """
  NATS message consumer for para.

  Subscribes to NATS subjects and routes messages to handlers.
  Uses standardized Reply format for request/reply patterns.

  All request/reply handlers should return responses using Reply helpers:
  - BotArmyLibraryRuntime.NATS.Reply.ok(data) for success
  - BotArmyLibraryRuntime.NATS.Reply.error(message, code) for errors
  """

  use GenServer
  require Logger
  alias BotArmyLibraryCore.NATS.Decoder
  alias BotArmyLibraryRuntime.NATS.{Connection, Reply}
  alias BotArmyLibraryRuntime.{Registry, Tracing}
  alias BotArmyPara.{Journal, ParaFs, ParaNotes}
  alias BotArmyPara.NATS.Requests

  @reconnect_delay_ms 5000
  @registry_heartbeat_ms 20_000
  @registry_bot_name "para"
  @version Mix.Project.config()[:version]

  # Base (unsuffixed) subjects — gated by leader role since air and mini would
  # otherwise both answer the same request and race for whichever reply lands
  # first. Node-suffixed variants (e.g. para.fs.search.mini) are for callers
  # that deliberately target one node and stay subscribed regardless of role.
  # Subjects that only one machine can honestly answer, because they drive hardware
  # attached to it. `HANDHELD_NODE` names the owner (default `air`). Measured
  # 2026-12-20: both para nodes believed they were primary, mini answered
  # para.handheld.state, and its checkout path did not exist — a live switch that
  # reported a missing file on the machine that owns the device. A node that cannot
  # reach the handheld must not answer for it.
  @local_subjects ["para.handheld.state", "para.handheld.switch"]

  @base_subjects [
    "para.fs.write",
    "para.fs.read",
    "para.fs.list",
    "para.fs.search",
    "para.capture.append",
    "para.note.route",
    "para.digest.generate",
    "para.system.config",
    "para.auth.get_write_token",
    # Handheld switches (Nova spare capacity, travel park). Primary only: the
    # device is on one machine, and this bot is the only one running as the
    # operator whose adb server owns it. See BotArmyPara.Handheld.
    "para.handheld.state",
    "para.handheld.switch",
    # Fleet health check target (make verify-bot-nats BOT=para). Primary only,
    # like every other base subject: two answers to one request is a race.
    "bot.para.health"
  ]

  # Register subjects with their metadata for runtime discovery
  @subjects [
    %{
      subject: "para.fs.write",
      type: :request_reply,
      description: "Write or append files under PARA_FS_ROOT with path guards"
    },
    %{
      subject: "para.fs.read",
      type: :request_reply,
      description: "Read file content from PARA_FS_ROOT"
    },
    %{
      subject: "para.fs.list",
      type: :request_reply,
      description: "List directory contents under PARA_FS_ROOT"
    },
    %{
      subject: "para.fs.search",
      type: :request_reply,
      description: "Search files by name or content under PARA_FS_ROOT"
    },
    %{
      subject: "para.capture.append",
      type: :request_reply,
      description: "Append a timestamped bot note into inbox/bots/<source>.md"
    },
    %{
      subject: "para.note.route",
      type: :request_reply,
      description: "Route a note into project/area logs (or inbox fallback)"
    },
    %{
      subject: "para.digest.generate",
      type: :request_reply,
      description: "Generate digest markdown from selected PARA files"
    },
    %{
      subject: "para.system.config",
      type: :request_reply,
      description: "Return PARA system configuration including root directory"
    },
    %{
      subject: "para.auth.get_write_token",
      type: :request_reply,
      description:
        "Retrieve PARA write token for authenticated operations (bootstrap endpoint, no auth required)"
    },
    %{
      subject: "para.handheld.state",
      type: :request_reply,
      description:
        "The two handheld switches as the verbs report them: nova (spare capacity) and travel (declared absence)"
    },
    %{
      subject: "para.handheld.switch",
      type: :request_reply,
      required: ["switch", "action"],
      description:
        "Ask for a switch change; answers accepted, then read para.handheld.state. switch=nova|travel, action=on|off|toggle|park|unpark"
    }
  ]

  def start_link(opts) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @impl true
  def init(opts) do
    Logger.info("Starting NATS consumer")

    state = %{
      base_subscriptions: [],
      node_subscriptions: [],
      conn: nil,
      opts: opts,
      registry_registered?: false,
      # LeaderElection announces the real role shortly after startup; defaulting
      # to standby means a not-yet-elected node never answers base subjects.
      role: :standby
    }

    {:ok, state, {:continue, :connect}}
  end

  @doc "The role this node currently holds. Used by the journal worker to reconcile."
  def role, do: GenServer.call(__MODULE__, :role, 5_000)

  @doc """
  Called by `BotArmyLibraryRuntime.LeaderElection`'s `on_role_change` callback.
  """
  def leader_role_changed(role) when role in [:primary, :standby] do
    GenServer.cast(__MODULE__, {:leader_role_changed, role})
  end

  @impl true
  @dialyzer {:no_missing_calls, handle_continue: 2}
  def handle_continue(:connect, state) do
    case GenServer.call(Connection, :get_connection, 5000) do
      {:ok, conn} ->
        Connection.subscribe_to_status()
        Logger.info("Connected to NATS, subscribing to topics")

        node_suffix = System.get_env("PARA_SYSTEM_NODE", "")

        # Node-specific variants (e.g., para.fs.search.air) are for callers that
        # deliberately target one node — always subscribed regardless of role.
        node_subjects =
          if node_suffix != "" do
            Enum.map(normal_subjects(), &"#{&1}.#{node_suffix}")
          else
            []
          end

        node_subscriptions = subscribe_subjects(conn, node_subjects)

        case Journal.ensure(conn) do
          :ok -> :ok
          {:error, reason} -> Logger.warning("journal unavailable: #{inspect(reason)}")
        end

        base_subscriptions =
          if state.role == :primary do
            subscribe_subjects(conn, normal_subjects())
          else
            Logger.info("Para consumer standby — not subscribing to base subjects")
            []
          end

        # Register subjects for runtime discovery and refresh before stale timeout.
        deployment_status = Application.get_env(:bot_army_para, :deployment_status, "deployed")
        Registry.register(@registry_bot_name, @subjects, @version, deployment_status)
        Process.send_after(self(), :registry_heartbeat, @registry_heartbeat_ms)

        {:noreply,
         %{
           state
           | base_subscriptions: base_subscriptions,
             node_subscriptions: node_subscriptions,
             conn: conn,
             registry_registered?: base_subscriptions != [] or node_subscriptions != []
         }}

      {:error, _reason} ->
        Logger.warning("NATS connection not ready, will retry")
        Process.send_after(self(), :connect_retry, @reconnect_delay_ms)
        {:noreply, state}
    end
  end

  @impl true
  def handle_call(:role, _from, state), do: {:reply, state.role, state}

  @impl true
  def handle_cast({:leader_role_changed, :primary}, %{conn: nil} = state) do
    Logger.warning(
      "Para consumer designated PRIMARY, but NATS not connected yet — will subscribe once connected"
    )

    {:noreply, %{state | role: :primary}}
  end

  def handle_cast({:leader_role_changed, :primary}, %{base_subscriptions: []} = state) do
    Logger.warning("Para consumer becoming PRIMARY — subscribing to base subjects")
    base_subscriptions = subscribe_subjects(state.conn, normal_subjects())

    # Re-register now that we hold subscriptions: if the election resolved AFTER
    # the NATS-connect path ran, the connect-time register happened while we were
    # standby and left registry_registered? false — the heartbeat gate then skips
    # renewal and the central registry sweeps us out after 40s (P10: para missing
    # from bots.list in the phase-04 VM run).
    Registry.register(@registry_bot_name, @subjects, @version)
    Process.send_after(self(), :registry_heartbeat, @registry_heartbeat_ms)

    # Two nodes listening on one JetStream deliver subject would both apply every
    # journaled write; the worker subscribes only while we are primary.
    Journal.Worker.role_changed(:primary)

    {:noreply,
     %{state | role: :primary, base_subscriptions: base_subscriptions, registry_registered?: true}}
  end

  def handle_cast({:leader_role_changed, :primary}, state) do
    Journal.Worker.role_changed(:primary)
    {:noreply, %{state | role: :primary}}
  end

  def handle_cast({:leader_role_changed, :standby}, state) do
    Logger.warning("Para consumer becoming STANDBY — unsubscribing from base subjects")

    if state.conn do
      Enum.each(state.base_subscriptions, &Gnat.unsub(state.conn, &1))
    end

    Journal.Worker.role_changed(:standby)

    {:noreply, %{state | role: :standby, base_subscriptions: []}}
  end

  @impl true
  def handle_info(:connect_retry, state) do
    {:noreply, state, {:continue, :connect}}
  end

  @impl true
  def handle_info({:msg, msg}, state) do
    Tracing.with_consumer_span(msg.topic, Map.get(msg, :headers), fn ->
      Logger.debug("Received NATS message on subject: #{msg.topic}")
      handle_message(msg, state)
    end)

    {:noreply, state}
  end

  @impl true
  def handle_info({:nats, :disconnected}, state) do
    Logger.warning("Disconnected from NATS, will reconnect")
    Process.send_after(self(), :connect_retry, @reconnect_delay_ms)

    {:noreply,
     %{
       state
       | base_subscriptions: [],
         node_subscriptions: [],
         conn: nil,
         registry_registered?: false
     }}
  end

  @impl true
  def handle_info({:nats, :connected}, state) do
    Logger.info("Reconnected to NATS, re-subscribing")
    {:noreply, state, {:continue, :connect}}
  end

  @impl true
  def handle_info(:registry_heartbeat, state) do
    has_subscriptions? = state.base_subscriptions != [] or state.node_subscriptions != []

    if state.registry_registered? and has_subscriptions? do
      Registry.register(@registry_bot_name, @subjects, @version)
      Process.send_after(self(), :registry_heartbeat, @registry_heartbeat_ms)
    end

    {:noreply, state}
  end

  @impl true
  def handle_info(:reconnect, state) do
    {:noreply, state, {:continue, :connect}}
  end

  # Message routing
  defp route_message(_message, topic) do
    # Route decoded messages to appropriate handlers
    Logger.debug("Routing message from #{topic}")
  end

  defp subscribe_subjects(conn, subjects) do
    subjects
    |> Enum.map(&subscribe_subject(conn, &1))
    |> Enum.reject(&is_nil/1)
  end

  defp subscribe_subject(conn, subject) do
    case Gnat.sub(conn, self(), subject) do
      {:ok, sub} ->
        Logger.info("Subscribed to #{subject}")
        sub

      {:error, reason} ->
        Logger.error("Failed to subscribe to #{subject}: #{inspect(reason)}")
        nil
    end
  end

  defp handle_message(msg, state) do
    cond do
      is_nil(msg.reply_to) ->
        handle_pubsub(msg)

      # A write is queued durably and applied by BotArmyPara.Journal.Worker, so a
      # restart between "arrived" and "written" redelivers it instead of losing it.
      Requests.mutating?(msg.topic) ->
        Requests.queue(msg, state.conn)

      # A read changes nothing; losing one costs a retry, so it answers here.
      true ->
        Requests.dispatch(msg, state.conn)
    end
  end

  @doc """
  Run one request to completion and publish its reply. Called from a task under
  `BotArmyPara.RequestTaskSupervisor`, never inline in the consumer.

  The handlers take a state map and only ever read `state.conn`, so a partial
  state is enough — there is no consumer state to mutate from here.

  Returns `:ok` when the reply was published and `{:error, reason}` when the
  request crashed, because the journal worker only acknowledges work it knows
  finished. A crash must be a redelivery, not a silent loss.
  """
  def run_request(msg, conn) do
    topic = normalize_subject(msg.topic)
    handle_request(%{msg | topic: topic}, %{conn: conn})
    :ok
  rescue
    error ->
      Logger.error("request on #{msg.topic} crashed: #{inspect(error)}")
      reply_crash(conn, msg.reply_to, error)
      {:error, error}
  catch
    :exit, reason ->
      Logger.error("request on #{msg.topic} exited: #{inspect(reason)}")
      reply_crash(conn, msg.reply_to, reason)
      {:error, reason}
  end

  defp reply_crash(conn, reply_to, reason) do
    if conn && reply_to do
      Gnat.pub(
        conn,
        reply_to,
        Reply.error("request crashed: #{inspect(reason)}", :internal_error)
      )
    end
  end

  # Strip .air or .mini suffix from topic to get the base subject,
  # e.g. "para.system.config.air" -> "para.system.config".
  @doc """
  Which base subjects this node may answer.

  Everything except the device-bound ones, plus those when this node is the one
  the device is attached to. Pure, so the rule is testable without a broker.
  """
  def base_subjects_for(node, handheld_node \\ handheld_node()) do
    Enum.filter(@base_subjects, fn subject ->
      subject not in @local_subjects or node == handheld_node
    end)
  end

  @doc "The node that owns the handheld device (`HANDHELD_NODE`, default `air`)."
  def handheld_node do
    System.get_env("HANDHELD_NODE") ||
      Application.get_env(:bot_army_para, :handheld_node, "air")
  end

  defp local_node, do: System.get_env("PARA_SYSTEM_NODE", "")

  defp normal_subjects, do: base_subjects_for(local_node())

  defp normalize_subject(topic) do
    topic
    |> String.replace_suffix(".air", "")
    |> String.replace_suffix(".mini", "")
  end

  # One table of what a request can be. A subject that is not here is not a
  # request this bot answers, and says so once at debug level rather than
  # silently doing nothing.
  @request_handlers %{
    "para.fs.write" => :handle_para_fs_write,
    "para.fs.read" => :handle_para_fs_read,
    "para.fs.list" => :handle_para_fs_list,
    "para.fs.search" => :handle_para_fs_search,
    "para.capture.append" => :handle_para_capture_append,
    "para.note.route" => :handle_para_note_route,
    "para.digest.generate" => :handle_para_digest_generate,
    "para.system.config" => :handle_para_system_config,
    "para.auth.get_write_token" => :handle_para_auth_get_write_token,
    "para.handheld.state" => :handle_handheld_state,
    "para.handheld.switch" => :handle_handheld_switch,
    "bot.para.health" => :handle_health
  }

  defp handle_request(msg, state) do
    base_subject = normalize_subject(msg.topic)
    msg_with_base = %{msg | topic: base_subject}

    case Map.fetch(@request_handlers, base_subject) do
      {:ok, handler} ->
        Logger.info("[handle_request] #{base_subject} (reply_to: #{msg.reply_to})")
        apply(__MODULE__, handler, [msg_with_base, state])

      :error ->
        Logger.debug("Unknown request/reply subject: #{msg.topic}")
    end
  end

  defp handle_pubsub(msg) do
    case Decoder.decode(msg.body) do
      {:ok, decoded_message} ->
        route_message(decoded_message, msg.topic)

      {:error, reason} ->
        Logger.warning("Failed to decode message from #{msg.topic}: #{inspect(reason)}")
    end
  end

  # Request/reply handlers
  @doc false
  def handle_para_fs_write(msg, state) do
    response =
      with {:ok, payload} <- decode_request_body(msg.body),
           {:ok, data} <- ParaFs.handle_write(payload) do
        Reply.ok(data)
      else
        {:error, message, code} ->
          Reply.error(message, code)

        {:error, :invalid_json} ->
          Reply.error("invalid JSON", :validation_error)
      end

    if state.conn do
      Gnat.pub(state.conn, msg.reply_to, response)
    end
  end

  @doc false
  def handle_para_fs_read(msg, state) do
    response =
      with {:ok, payload} <- decode_request_body(msg.body),
           {:ok, data} <- ParaFs.handle_read(payload) do
        Reply.ok(data)
      else
        {:error, message, code} ->
          Reply.error(message, code)

        {:error, :invalid_json} ->
          Reply.error("invalid JSON", :validation_error)
      end

    if state.conn do
      Gnat.pub(state.conn, msg.reply_to, response)
    end
  end

  @doc false
  def handle_para_fs_list(msg, state) do
    response =
      with {:ok, payload} <- decode_request_body(msg.body),
           {:ok, data} <- ParaFs.handle_list(payload) do
        Reply.ok(data)
      else
        {:error, message, code} ->
          Reply.error(message, code)

        {:error, :invalid_json} ->
          Reply.error("invalid JSON", :validation_error)
      end

    if state.conn do
      Gnat.pub(state.conn, msg.reply_to, response)
    end
  end

  @doc false
  def handle_para_fs_search(msg, state) do
    Logger.info("[para.fs.search] Spawning async search task for #{msg.reply_to}")

    case BotArmyPara.SearchWorker.spawn_search(
           BotArmyPara.SearchTaskSupervisor,
           msg.body,
           state.conn,
           msg.reply_to,
           msg.topic
         ) do
      {:ok, _pid} ->
        Logger.info("[para.fs.search] Search task spawned successfully")

      {:error, reason} ->
        Logger.error("[para.fs.search] Failed to spawn search task: #{inspect(reason)}")

        if state.conn do
          error_response = Reply.error("search task spawn failed", :internal_error)
          Gnat.pub(state.conn, msg.reply_to, error_response)
        end
    end
  end

  @doc false
  def handle_para_capture_append(msg, state) do
    response =
      with {:ok, payload} <- decode_request_body(msg.body),
           {:ok, data} <- ParaNotes.capture_append(payload) do
        Reply.ok(data)
      else
        {:error, message, code} -> Reply.error(message, code)
        {:error, :invalid_json} -> Reply.error("invalid JSON", :validation_error)
      end

    if state.conn, do: Gnat.pub(state.conn, msg.reply_to, response)
  end

  @doc false
  def handle_para_note_route(msg, state) do
    response =
      with {:ok, payload} <- decode_request_body(msg.body),
           {:ok, data} <- ParaNotes.route_note(payload) do
        Reply.ok(data)
      else
        {:error, message, code} -> Reply.error(message, code)
        {:error, :invalid_json} -> Reply.error("invalid JSON", :validation_error)
      end

    if state.conn, do: Gnat.pub(state.conn, msg.reply_to, response)
  end

  @doc false
  def handle_para_digest_generate(msg, state) do
    response =
      with {:ok, payload} <- decode_request_body(msg.body),
           {:ok, data} <- ParaNotes.digest_generate(payload) do
        Reply.ok(data)
      else
        {:error, message, code} -> Reply.error(message, code)
        {:error, :invalid_json} -> Reply.error("invalid JSON", :validation_error)
      end

    if state.conn, do: Gnat.pub(state.conn, msg.reply_to, response)
  end

  @doc false
  def handle_para_system_config(msg, state) do
    Logger.info(
      "[para.system.config] Handler invoked, state.conn present: #{inspect(state.conn != nil)}"
    )

    # Determine system node from environment variable or extract from Erlang node name
    system_node =
      case System.get_env("PARA_SYSTEM_NODE") do
        nil ->
          # Extract hostname from Erlang node name (format: para_bot@hostname)
          case Node.self() do
            :nonode@nohost ->
              "unknown"

            node ->
              node
              |> Atom.to_string()
              |> String.split("@")
              |> List.last()
          end

        value ->
          value
      end

    response =
      Reply.ok(%{
        "root_directory" =>
          System.get_env("PARA_FS_ROOT") || Path.expand("~/Documents/personal_os"),
        "version" => @version,
        "system_node" => system_node,
        "available_subjects" => Enum.map(@subjects, & &1.subject)
      })

    if state.conn, do: Gnat.pub(state.conn, msg.reply_to, response)
  end

  @doc """
  `para.handheld.state` — both switches, read from the things that own them.

  Answers even when a verb is unwell: a switch that cannot be read is `known:
  false` with the reason, never a missing row. A surface that draws only what it
  could read tells a person the switch does not exist.
  """
  def handle_handheld_state(msg, state) do
    response = handheld_state_reply()
    if state.conn, do: Gnat.pub(state.conn, msg.reply_to, response)
  rescue
    error ->
      Logger.warning("para.handheld.state failed: #{inspect(error)}")

      if state.conn,
        do:
          Gnat.pub(
            state.conn,
            msg.reply_to,
            Reply.error("handheld state unavailable", :unavailable)
          )
  end

  @doc "The reply for `para.handheld.state`, without a connection."
  def handheld_state_reply, do: Reply.ok(BotArmyPara.Handheld.read())

  @doc """
  `para.handheld.switch` — accept, then poll `para.handheld.state`.

  Refusals name what was refused: an unknown switch lists the switches it has, a
  missing field is `missing_fields` with `missing: ["until"]`, a date that is not
  real is `bad_date` quoting it back, and a second press while the first is still
  running is `already_running` with what is running. Silence would be read as a
  dead door, and a press that "worked" while nothing happened is worse.
  """
  def handle_handheld_switch(msg, state) do
    response = handheld_switch_reply(msg.body)
    if state.conn, do: Gnat.pub(state.conn, msg.reply_to, response)
  rescue
    error ->
      Logger.warning("para.handheld.switch failed: #{inspect(error)}")

      if state.conn,
        do:
          Gnat.pub(
            state.conn,
            msg.reply_to,
            Reply.error("handheld switch unavailable", :unavailable)
          )
  end

  @doc """
  The reply for one `para.handheld.switch` body, without a connection.

  Split out so the refusals are testable by replaying a real request body: the bus
  is a transport, and a door whose refusals can only be tested through a broker is
  a door whose refusals are untested.
  """
  def handheld_switch_reply(body) do
    with {:ok, payload} <- decode_request_body(body),
         {:ok, switch} <- field(payload, "switch"),
         {:ok, action} <- field(payload, "action"),
         {:ok, running} <-
           BotArmyPara.Handheld.switch(switch, action,
             until: payload["until"],
             reason: payload["reason"]
           ) do
      Reply.ok(%{
        "accepted" => true,
        "switch" => running["switch"],
        "action" => running["action"],
        "note" => running["note"],
        "started_at" => running["started_at"],
        "then" => "read para.handheld.state; last says what the verb printed"
      })
    else
      {:error, :invalid_json} ->
        Reply.error("invalid JSON", :validation_error)

      {:error, code, message} ->
        Reply.error(message, code)

      {:error, code, message, field} ->
        with_missing(Reply.error(message, code), field)
    end
  end

  # `Reply.error/2` answers an encoded string, so the field list is added to the
  # map it encodes rather than to its bytes.
  defp with_missing(reply, field) do
    reply |> Jason.decode!() |> Map.put("missing", [field]) |> Jason.encode!()
  end

  defp field(payload, name) do
    case payload[name] do
      value when is_binary(value) and value != "" ->
        {:ok, value}

      _ ->
        {:error, :missing_fields,
         "para.handheld.switch needs switch and action; missing: #{name}", name}
    end
  end

  @doc """
  `bot.para.health` — the answer `make verify-bot-nats BOT=para` looks for.

  It reports the write queue as well as liveness: a bot that is up but not
  applying writes is not healthy in the way this service now needs to be
  healthy. `status` is `ok` only when the queue is draining.
  """
  def handle_health(msg, state) do
    response = Reply.ok(health_payload())

    if state.conn, do: Gnat.pub(state.conn, msg.reply_to, response)
  rescue
    error ->
      Logger.warning("health handler failed: #{inspect(error)}")

      if state.conn,
        do: Gnat.pub(state.conn, msg.reply_to, Reply.error("health unavailable", :unavailable))
  catch
    :exit, reason ->
      Logger.warning("health handler could not reach the journal worker: #{inspect(reason)}")

      if state.conn,
        do: Gnat.pub(state.conn, msg.reply_to, Reply.error("health unavailable", :unavailable))
  end

  @doc "The health answer as a map, without a connection. Tested directly."
  def health_payload do
    journal = journal_health()

    status =
      case journal[:signal] do
        :nominal -> "healthy"
        :degraded -> "degraded"
        :critical -> "critical"
        _ -> "unknown"
      end

    %{
      "status" => status,
      "service" => "para",
      "version" => @version,
      "role" => to_string(journal[:role] || :unknown),
      "journal" => %{
        "signal" => to_string(journal[:signal] || :unknown),
        "listening" => journal[:listening],
        "pending" => get_in(journal, [:stats, :pending]),
        "ack_pending" => get_in(journal, [:stats, :ack_pending]),
        "delivered" => get_in(journal, [:stats, :delivered])
      },
      "at" => DateTime.utc_now() |> DateTime.to_iso8601()
    }
  end

  # A bot whose worker is down is still up; it just cannot say anything about
  # its queue. Report that as unknown rather than crashing the health answer.
  defp journal_health do
    BotArmyPara.Journal.Worker.health()
  catch
    :exit, _ -> %{role: :unknown, listening: false, signal: :unknown, stats: nil}
  end

  @doc false
  def handle_para_auth_get_write_token(msg, state) do
    response =
      case System.get_env("PARA_FS_WRITE_TOKEN", "") do
        token when is_binary(token) and byte_size(token) > 0 ->
          Reply.ok(%{
            "write_token" => token,
            "expires_at" => nil,
            "auth_required" => true,
            "token_length" => byte_size(token)
          })

        _ ->
          Reply.ok(%{
            "auth_required" => false,
            "write_token" => nil,
            "message" => "No write token configured - all operations are public"
          })
      end

    if state.conn, do: Gnat.pub(state.conn, msg.reply_to, response)
  end

  defp decode_request_body(body) when is_binary(body) do
    case Jason.decode(body) do
      {:ok, payload} when is_map(payload) -> {:ok, payload}
      _ -> {:error, :invalid_json}
    end
  end

  defp decode_request_body(%{} = payload), do: {:ok, payload}
  defp decode_request_body(_), do: {:error, :invalid_json}
end
