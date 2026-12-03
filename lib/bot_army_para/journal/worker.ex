defmodule BotArmyPara.Journal.Worker do
  @moduledoc """
  Executes journaled requests, and executes them again if the bot died halfway.

  ## The loop

  A durable push consumer (`para_worker`) sits on `PARA_JOURNAL`, filtered to
  `para.journal.req`, delivering to `para.work.journal`. The consumer's position
  is on the server, so "where we got to" survives a restart: the bot comes back,
  receives everything it never acknowledged, and applies it.

  Each delivered entry is run in a task (never inline), and acknowledged **after**
  the handler finished. If the process dies mid-write, the ack never happens and
  the server redelivers after `ack_wait`. If the handler fails, the entry is
  nacked and retried up to `max_deliver` times; on the last failure it is parked
  on `para.journal.parked` with the reason and the body instead of being dropped.

  ## What keeps a replay from doing damage

  At-least-once means "may happen twice". `BotArmyPara.Journal.Replay` decides
  whether a second application is harmless:

  - a **first** delivery always applies, whatever it is — that is the request;
  - a **redelivery** of an idempotent write (`mode: "write"`) or a read is
    applied again;
  - a **redelivery** of an append (`para.capture.append`, `para.note.route`,
    `mode: "append"`) is parked on `para.journal.parked` with the reason and
    the body.

  That distinction is the whole trick. Parking every append would break captures
  the moment this shipped (it did, for two writes, before `delivery_count` was
  read); re-applying them blindly would duplicate notes. Only a redelivery is a
  replay, and only a replay is judged.

  ## Where it starts

  The durable consumer is created with `deliver_policy: :new`: the first boot
  takes only entries recorded from then on. Replaying the entries that the
  previous release already applied inline would mean re-applying identical
  writes and parking appends that are not actually stuck. The window this
  leaves open is the replacement itself — until the new release stops
  answering `para.fs.write` directly, the old code is still applying them — and
  after the first creation the durable remembers its position, so restarts
  resume rather than reset.

  ## Leader election

  Only the primary subscribes. Two nodes listening on one deliver subject would
  both execute every entry; the standby holds its place in the stream and takes
  over when the role changes.
  """

  use GenServer
  require Logger

  alias BotArmyLibraryRuntime.NATS.{Connection, JetStream}
  alias BotArmyPara.Journal
  alias BotArmyPara.Journal.{Diagnostics, Replay}

  # The delivery subject must sit OUTSIDE the stream's own subjects: delivering
  # into the stream would make the consumer feed itself, and NATS refuses it
  # ("consumer deliver subject forms a cycle", err_code 10081) — which is how
  # this constant was found.
  @deliver_subject "para.work.journal"
  @durable "para_worker"
  @ack_wait_ns 30_000_000_000
  @max_deliver 5
  # Parked entries go back into the journal stream, not to `dlq.para`: no stream
  # captured that subject, so parking there was a slower way of dropping the
  # entry. The worker's consumer filters on `para.journal.req`, so a parked entry
  # is stored and readable but never executed.
  @park_subject "para.journal.parked"

  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @doc "Where the consumer pushes entries. Outside the stream's own subjects."
  def deliver_subject, do: @deliver_subject

  @doc "The journal subject this consumer drains."
  def filter_subject, do: Journal.record_subject()

  @doc "Where un-replayable redeliveries are parked. Must be captured by the stream."
  def park_subject, do: @park_subject

  @doc "The durable consumer's name on the server."
  def durable, do: @durable

  @doc "Called by the consumer when leader election settles."
  def role_changed(role) when role in [:primary, :standby] do
    GenServer.cast(__MODULE__, {:role, role})
  end

  @reconcile_ms 15_000

  @impl true
  def init(opts) do
    # Leader election fires its callback once, possibly before this process
    # exists; the periodic reconcile is the safety net so a lost cast cannot
    # leave the queue unread.
    Process.send_after(self(), :reconcile, Keyword.get(opts, :reconcile_ms, 2_000))

    {:ok,
     %{
       conn: nil,
       sub: nil,
       diag_subs: [],
       role: Keyword.get(opts, :role, :standby),
       stats: nil,
       stats_at: nil
     }}
  end

  @impl true
  def handle_cast({:role, :primary}, state) do
    case subscribe(state) do
      {:ok, state} ->
        {:noreply, state}

      {:error, reason, state} ->
        Logger.warning("journal worker could not start: #{inspect(reason)}")
        Process.send_after(self(), :retry, 5_000)
        {:noreply, state}
    end
  end

  def handle_cast({:role, :standby}, state) do
    {:noreply, unsubscribe(%{state | role: :standby})}
  end

  @impl true
  def handle_info(:reconcile, state) do
    Process.send_after(self(), :reconcile, @reconcile_ms)
    state = refresh_stats(state)

    case role() do
      :primary -> handle_cast({:role, :primary}, state)
      _ -> handle_cast({:role, :standby}, state)
    end
  end

  @impl true
  def handle_info(:retry, %{role: :primary} = state) do
    case subscribe(state) do
      {:ok, state} ->
        {:noreply, state}

      {:error, _reason, state} ->
        Process.send_after(self(), :retry, 5_000)
        {:noreply, state}
    end
  end

  def handle_info(:retry, state), do: {:noreply, state}

  # A delivered journal entry. Never handled inline: the handler may take a while,
  # and the ack must wait for it, so both live in the task.
  def handle_info({:msg, msg}, state) do
    cond do
      entry_topic?(msg.topic) ->
        run(msg, state.conn)

      msg.topic == Diagnostics.stats_subject() ->
        # Answering asks the server a question. Doing that here would block the
        # same mailbox that delivers journal entries — this worker once spent
        # its life waiting on its own diagnostics and applied nothing.
        reply_in_task(msg, state.conn, fn -> stats_payload(state) end)

      msg.topic == Diagnostics.parked_subject() ->
        reply_in_task(msg, state.conn, fn -> parked_payload(msg, state.conn) end)

      true ->
        :ok
    end

    {:noreply, state}
  end

  def handle_info({:journal_stats, {:ok, stats}}, state) do
    {:noreply, %{state | stats: stats, stats_at: DateTime.utc_now()}}
  end

  # Keep the last good sample: a brief timeout must not read as an empty queue.
  def handle_info({:journal_stats, {:error, _reason}}, state), do: {:noreply, state}

  # A diagnostics answer computed off the mailbox comes back here to be sent.
  def handle_info({:diagnostic_reply, msg, payload}, state) do
    reply(msg, state.conn, payload)
    {:noreply, state}
  end

  def handle_info(_other, state), do: {:noreply, state}

  @doc """
  Is this message one of the journal's own entries?

  JetStream delivers on `para.work.journal` but the message's subject is the one
  it was published to — `para.journal.req`. Matching only the delivery subject
  made every entry fall through the dispatch and vanish while the server kept
  delivering it: the ack never came, `pending` stayed 0, and the health signal
  was happy. Accept both names.
  """
  def entry_topic?(topic), do: topic in [@deliver_subject, Journal.record_subject()]

  defp role do
    BotArmyPara.NATS.Consumer.role()
  catch
    :exit, _ -> :standby
  end

  defp subscribe(%{sub: sub} = state) when not is_nil(sub), do: {:ok, state}

  defp subscribe(state) do
    with {:ok, conn} <- GenServer.call(Connection, :get_connection, 5_000),
         :ok <- ensure_consumer(conn),
         {:ok, sub} <- Gnat.sub(conn, self(), @deliver_subject),
         {:ok, diag_subs} <- subscribe_diagnostics(conn) do
      Logger.info("journal worker listening on #{@deliver_subject} (#{@durable})")
      {:ok, %{state | conn: conn, sub: sub, diag_subs: diag_subs, role: :primary}}
    else
      {:error, reason} -> {:error, reason, state}
    end
  end

  defp subscribe_diagnostics(conn) do
    subjects = [Diagnostics.stats_subject(), Diagnostics.parked_subject()]

    Enum.reduce_while(subjects, {:ok, []}, fn subject, {:ok, acc} ->
      case Gnat.sub(conn, self(), subject) do
        {:ok, sid} -> {:cont, {:ok, [sid | acc]}}
        {:error, reason} -> {:halt, {:error, reason}}
      end
    end)
  end

  defp ensure_consumer(conn) do
    with :ok <- Journal.ensure(conn) do
      JetStream.ensure_consumer(conn, Journal.stream_name(), @durable,
        deliver_subject: deliver_subject(),
        filter_subject: Journal.record_subject(),
        deliver_policy: :new,
        ack_policy: :explicit,
        ack_wait: @ack_wait_ns,
        max_deliver: @max_deliver
      )
    end
  end

  defp unsubscribe(%{sub: nil} = state), do: state

  defp unsubscribe(%{conn: conn, sub: sub, diag_subs: diag_subs} = state) do
    Enum.each([sub | diag_subs], &Gnat.unsub(conn, &1))
    %{state | sub: nil, diag_subs: []}
  end

  defp run(msg, conn) do
    case Replay.request(msg) do
      nil ->
        Logger.warning("journal entry with no x-para-subject parked on #{@park_subject}")
        park(conn, msg, "missing x-para-subject")

      %{topic: subject, body: body} = request ->
        case Replay.policy(subject, body, Replay.delivery_count(msg)) do
          :apply ->
            execute(msg, request, conn)

          :park ->
            Logger.info("redelivered #{subject} is not idempotent — parked on #{@park_subject}")

            park(
              conn,
              msg,
              "redelivery ##{Replay.delivery_count(msg)} of a non-idempotent #{subject}"
            )
        end
    end
  end

  defp execute(msg, request, conn) do
    supervisor = BotArmyPara.RequestTaskSupervisor

    case Task.Supervisor.start_child(supervisor, fn ->
           finish(msg, request, conn)
         end) do
      {:ok, _pid} ->
        :ok

      {:error, reason} ->
        # No worker slot: the entry is left unacknowledged so the server
        # redelivers it rather than dropping it — except on the last delivery,
        # where redelivery is exactly what will not happen.
        if Replay.exhausted?(Replay.delivery_count(msg), @max_deliver) do
          Logger.warning(
            "journal worker saturated on final delivery, parking: #{inspect(reason)}"
          )

          park(conn, msg, "no worker slot on delivery #{@max_deliver}: #{inspect(reason)}")
        else
          Logger.warning(
            "journal worker saturated, leaving entry for redelivery: #{inspect(reason)}"
          )
        end
    end
  end

  @doc false
  # The entry point a delivered message takes. Public so the park path can be
  # driven through the real ack/nack/park code without a broker; nothing else
  # calls it.
  def handle_entry(msg, conn), do: run(msg, conn)

  defp finish(msg, request, conn) do
    case run_request(request, conn) do
      :ok ->
        JetStream.ack(msg)
        Logger.info("journal entry applied: #{request.topic}")

      {:error, reason} ->
        fail(msg, request, reason, conn)
    end
  end

  # Which function runs a request is read once per entry so a test can pass a
  # failing handler through the real retry path. Production never sets it.
  defp run_request(request, conn) do
    runner =
      Application.get_env(
        :bot_army_para,
        :request_runner,
        &BotArmyPara.NATS.Consumer.run_request/2
      )

    runner.(request, conn)
  end

  # A nack is the true statement about a failed handler, and the server answers
  # it by redelivering — until `max_deliver`. After that the answer is nothing at
  # all, so the last failure has to become an artifact here.
  defp fail(msg, request, reason, conn) do
    delivered = Replay.delivery_count(msg)

    if Replay.exhausted?(delivered, @max_deliver) do
      Logger.warning(
        "journal entry exhausted #{@max_deliver} deliveries, parking: #{request.topic} #{inspect(reason)}"
      )

      park(conn, msg, "failed on delivery #{delivered} of #{@max_deliver}: #{inspect(reason)}")
    else
      Logger.warning(
        "journal entry failed, asking for redelivery: #{request.topic} #{inspect(reason)}"
      )

      JetStream.nack(msg)
    end
  end

  defp park(conn, msg, reason) do
    payload = Replay.dlq_payload(msg, reason) |> Jason.encode!()

    if conn do
      Gnat.pub(conn, @park_subject, payload, headers: [{"x-dlq-source", "para.journal"}])
    end

    JetStream.ack(msg)
  rescue
    # Gnat's publish is asynchronous and reports nothing through its return, so a
    # raise here is the only signal we get. Do not ack: a redelivery can still
    # apply it or park it again. On the last delivery this is a loss, and the log
    # says so rather than pretending the park happened.
    error ->
      Logger.error(
        "could not park journal entry, not acked: #{inspect(error)} #{inspect(reason)}"
      )
  end

  @doc """
  Is the queue being drained, as far as this node can tell?

  Returns `%{signal: :nominal | :degraded | :critical, ...numbers}`. A stall is
  `:degraded`, not silence: the health envelope is the only thing in the fleet
  that watches this number.
  """
  def health, do: GenServer.call(__MODULE__, :health, 5_000)

  @doc false
  def signal(%{role: :standby}), do: :nominal
  def signal(%{listening: false}), do: :degraded

  def signal(%{stats: nil}), do: :degraded

  def signal(%{stats: %{pending: pending}}) when is_integer(pending) and pending > 100,
    do: :critical

  def signal(%{stats: %{pending: pending}}) when is_integer(pending) and pending > 0,
    do: :degraded

  def signal(_), do: :nominal

  @impl true
  def handle_call(:health, _from, state) do
    payload = %{
      role: state.role,
      listening: not is_nil(state.sub),
      stats: state.stats,
      stats_at: state.stats_at
    }

    {:reply, Map.put(payload, :signal, signal(payload)), state}
  end

  # Sampling depth is a network round trip. It runs in a task and comes back as
  # a message, so a slow server costs a sample, never a delivered entry.
  defp refresh_stats(%{conn: nil} = state), do: state

  defp refresh_stats(state) do
    conn = state.conn
    parent = self()

    Task.Supervisor.start_child(BotArmyPara.RequestTaskSupervisor, fn ->
      send(parent, {:journal_stats, Diagnostics.stats(conn)})
    end)

    state
  end

  defp stats_payload(state) do
    %{
      ok: true,
      role: state.role,
      listening: not is_nil(state.sub),
      signal: signal(%{role: state.role, listening: not is_nil(state.sub), stats: state.stats}),
      stats: state.stats,
      stats_at: state.stats_at && DateTime.to_iso8601(state.stats_at)
    }
  end

  defp parked_payload(msg, conn) do
    limit =
      case Jason.decode(msg.body || "{}") do
        {:ok, %{"limit" => limit}} -> limit
        _ -> 5
      end

    case Diagnostics.parked(conn, limit) do
      {:ok, entries} -> %{ok: true, count: length(entries), entries: entries}
      {:error, reason} -> %{ok: false, error: inspect(reason)}
    end
  end

  defp reply_in_task(msg, _conn, fun) do
    parent = self()

    Task.Supervisor.start_child(BotArmyPara.RequestTaskSupervisor, fn ->
      send(parent, {:diagnostic_reply, msg, fun.()})
    end)

    :ok
  end

  defp reply(msg, conn, payload) when is_pid(conn) or is_atom(conn) do
    Gnat.pub(conn, msg.reply_to, Jason.encode!(payload))
  rescue
    error -> Logger.warning("could not answer #{msg.topic}: #{inspect(error)}")
  end

  defp reply(%{reply_to: nil}, _conn, _payload), do: :ok

  defp reply(_msg, _conn, _payload), do: :ok
end
