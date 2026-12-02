defmodule BotArmyPara.NATS.Requests do
  @moduledoc """
  Hands each request to a task instead of answering it in the consumer's mailbox.

  ## The defect this fixes

  The consumer GenServer used to run every handler inline:

      handle_info({:msg, msg}, state) -> handle_message(msg, state)

  All handlers — read, write, list, capture, note routing, digest — therefore ran
  one at a time, in the same process that also owns the subscription and the
  registry heartbeat. One slow call (a 40 MB read, a walk of a cold directory,
  a request that hit a spinning disk) delayed every request behind it, and the
  caller saw a plain timeout. Requests do not queue anywhere in that design; they
  wait in a mailbox, invisible, and the caller cannot tell "queued" from "lost".

  Now the consumer's only job is to accept the message, journal it, and start a
  task. The task runs the same handler and publishes the same reply. A slow call
  delays its own reply and nothing else.

  ## What this does not give you

  Order is not preserved between two requests to the same file. Two appends to
  one file can interleave; two writes to one path last-write-wins, as before.
  Before, order was accidental (serial handling); now it is not promised at all.
  A caller that needs ordering should wait for its reply before sending the next
  request — which is what every current caller already does, because request/reply
  is synchronous by nature.

  ## The two seams

  - `:journal` — anything answering `record(conn, topic, body, opts)`. Defaults to
    `BotArmyPara.Journal`; tests pass a recorder.
  - `:supervisor` — a `Task.Supervisor` name. Defaults to
    `BotArmyPara.RequestTaskSupervisor`.
  - `:handler` / `:pub` — the work and the way a refusal is published. Both
    default to the real ones; a test injects its own.

  Dispatch never raises: a journal failure is logged and ignored, and a refused
  task gets an immediate `:unavailable` reply rather than silence, so the caller
  learns the bot is saturated instead of waiting out its timeout.

  ## Reads answer here, writes go through the queue

  `dispatch/3` is for requests that change nothing: read, list, search, digest,
  config. A read that is lost costs the caller one retry and no data, so reads
  are **not** journaled: the worker drains the journal, and a journaled read
  would be executed a second time by the worker for no benefit. (It was, for
  about a minute: every read on the bus ran twice and sent a reply to an inbox
  nobody was listening on.)

  `queue/3` is for requests that change a file. Those are journaled and *only*
  journaled — the reply comes from `BotArmyPara.Journal.Worker`, which executes
  the entry and acknowledges it after the write landed. That ordering is what
  makes recovery possible: an entry the bot never acknowledged is delivered
  again after a restart. If the journal is unavailable, `queue/3` falls back to
  running the request directly, because a durability guarantee that drops work
  is worse than a missing guarantee.
  """

  require Logger

  alias BotArmyLibraryRuntime.NATS.Reply

  @default_journal BotArmyPara.Journal
  @default_supervisor BotArmyPara.RequestTaskSupervisor

  @doc """
  Is this a request that changes a file? Those go through the durable queue.
  """
  defdelegate mutating?(subject), to: BotArmyPara.Journal.Replay

  @doc """
  Run the request in a task. Returns `:ok` once the task is started (not once the
  work is done). Nothing is journaled here: this path is for reads and for the
  fallback when a write cannot be journaled.
  """
  @spec dispatch(map(), pid() | atom() | nil, keyword()) :: :ok
  def dispatch(msg, conn, opts \\ []) do
    supervisor = Keyword.get(opts, :supervisor, @default_supervisor)
    handler = Keyword.get(opts, :handler, &BotArmyPara.NATS.Consumer.run_request/2)
    pub = Keyword.get(opts, :pub, &Gnat.pub/4)

    case Task.Supervisor.start_child(supervisor, fn -> handler.(msg, conn) end) do
      {:ok, _pid} ->
        :ok

      {:error, reason} ->
        Logger.warning("para is saturated, refusing #{msg.topic}: #{inspect(reason)}")
        reject(pub, conn, msg.reply_to, reason)
        :ok
    end
  end

  @doc """
  Journal a mutating request and let the worker apply it.

  Nothing executes here. The entry lands in `PARA_JOURNAL`; `Journal.Worker`
  applies it and acks, so a restart between "arrived" and "written" redelivers
  the work instead of losing it. Falls back to inline dispatch if the journal
  refuses the record.
  """
  @spec queue(map(), pid() | atom() | nil, keyword()) :: :ok
  def queue(msg, conn, opts \\ []) do
    journal = Keyword.get(opts, :journal, @default_journal)

    case record(journal, conn, msg) do
      :ok ->
        :ok

      {:error, reason} ->
        Logger.warning("journal unavailable (#{inspect(reason)}), applying #{msg.topic} directly")
        dispatch(msg, conn, opts)
    end
  end

  defp record(nil, _conn, _msg), do: :ok

  defp record(journal, conn, msg) do
    case journal.record(conn, msg.topic, msg.body, reply_to: msg.reply_to) do
      :ok ->
        :ok

      {:error, reason} ->
        # Journaling is a safety net, not a gate. A read that arrived is still
        # served when the net is missing (a write falls back to direct dispatch).
        Logger.warning("could not journal #{msg.topic}: #{inspect(reason)}")
        {:error, reason}
    end
  rescue
    error ->
      Logger.warning("journal raised on #{msg.topic}: #{inspect(error)}")
      {:error, error}
  end

  defp reject(pub, conn, reply_to, reason) do
    if conn && reply_to do
      reply =
        Reply.error("para is at capacity, request not started (#{inspect(reason)})", :unavailable)

      pub.(conn, reply_to, reply, [])
    end

    :ok
  rescue
    error -> Logger.warning("could not publish rejection: #{inspect(error)}")
  catch
    :exit, _ -> :ok
  end
end
