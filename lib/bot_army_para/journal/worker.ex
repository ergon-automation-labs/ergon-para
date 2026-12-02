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
  nacked and retried up to `max_deliver` times.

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
  alias BotArmyPara.Journal.Replay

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
    {:ok, %{conn: nil, sub: nil, role: Keyword.get(opts, :role, :standby)}}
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
    run(msg, state.conn)
    {:noreply, state}
  end

  def handle_info(_other, state), do: {:noreply, state}

  defp role do
    BotArmyPara.NATS.Consumer.role()
  catch
    :exit, _ -> :standby
  end

  defp subscribe(%{sub: sub} = state) when not is_nil(sub), do: {:ok, state}

  defp subscribe(state) do
    with {:ok, conn} <- GenServer.call(Connection, :get_connection, 5_000),
         :ok <- ensure_consumer(conn),
         {:ok, sub} <- Gnat.sub(conn, self(), @deliver_subject) do
      Logger.info("journal worker listening on #{@deliver_subject} (#{@durable})")
      {:ok, %{state | conn: conn, sub: sub, role: :primary}}
    else
      {:error, reason} -> {:error, reason, state}
    end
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

  defp unsubscribe(%{conn: conn, sub: sub} = state) do
    Gnat.unsub(conn, sub)
    %{state | sub: nil}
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
        # No worker slot: leave the entry unacknowledged so the server redelivers
        # it rather than dropping it.
        Logger.warning(
          "journal worker saturated, leaving entry for redelivery: #{inspect(reason)}"
        )
    end
  end

  defp finish(msg, request, conn) do
    case BotArmyPara.NATS.Consumer.run_request(request, conn) do
      :ok ->
        JetStream.ack(msg)
        Logger.info("journal entry applied: #{request.topic}")

      {:error, reason} ->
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
    error -> Logger.warning("could not park journal entry: #{inspect(error)}")
  end
end
