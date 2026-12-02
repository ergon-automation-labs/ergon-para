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
  """

  require Logger

  alias BotArmyLibraryRuntime.NATS.Reply

  @default_journal BotArmyPara.Journal
  @default_supervisor BotArmyPara.RequestTaskSupervisor

  @doc """
  Journal the request, then run it in a task. Returns `:ok` once the task is
  started (not once the work is done).
  """
  @spec dispatch(map(), pid() | atom() | nil, keyword()) :: :ok
  def dispatch(msg, conn, opts \\ []) do
    journal = Keyword.get(opts, :journal, @default_journal)
    supervisor = Keyword.get(opts, :supervisor, @default_supervisor)
    handler = Keyword.get(opts, :handler, &BotArmyPara.NATS.Consumer.run_request/2)
    pub = Keyword.get(opts, :pub, &Gnat.pub/4)

    record(journal, conn, msg)

    case Task.Supervisor.start_child(supervisor, fn -> handler.(msg, conn) end) do
      {:ok, _pid} ->
        :ok

      {:error, reason} ->
        Logger.warning("para is saturated, refusing #{msg.topic}: #{inspect(reason)}")
        reject(pub, conn, msg.reply_to, reason)
        :ok
    end
  end

  defp record(journal, conn, msg) do
    case journal.record(conn, msg.topic, msg.body, reply_to: msg.reply_to) do
      :ok ->
        :ok

      {:error, reason} ->
        # Journaling is a safety net, not a gate. A request that arrived is
        # still served when the net is missing.
        Logger.warning("could not journal #{msg.topic}: #{inspect(reason)}")
        :ok
    end
  rescue
    error ->
      Logger.warning("journal raised on #{msg.topic}: #{inspect(error)}")
      :ok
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
