defmodule BotArmyPara.Journal do
  @moduledoc """
  A durable record of every request the para bot was asked to perform.

  ## Why

  Request/reply over core NATS is lossy by construction: if the bot is down,
  restarting, or stuck behind a slow filesystem call, the request is gone and
  the caller only knows it timed out. The write that was supposed to happen
  never happened anywhere — not in the file, not in a log, not on disk.

  This module closes that hole. Every request that reaches the consumer is
  published to a JetStream stream (`PARA_JOURNAL`) *before* it is handled, so
  the intent is on disk even if the handling dies. The stream keeps 30 days of
  requests at file storage.

  The journal copy goes to `para.journal.req`, never to the original subject,
  so a stored request can not echo back and be executed twice.

  ## What a stored entry carries

  - the request body, unchanged (so it can be replayed verbatim)
  - `x-para-subject` — what it was addressed to, e.g. `para.fs.write`
  - `x-para-reply-to` — the caller's inbox, for diagnosing who waited
  - `x-para-node` — which node received it (`air`, `mini`, or unset)
  - `x-para-at` — ISO-8601 receipt time

  ## Failure policy

  Recording is best effort on purpose. A journal that is unavailable must not
  turn a working write into a failed one: `record/4` returns `{:error, reason}`
  and the caller logs it and carries on. The alternative — refusing to serve
  because the audit trail is down — makes the journal a new single point of
  failure, which is worse than the hole it fills.
  """

  require Logger

  alias BotArmyLibraryRuntime.NATS.JetStream

  @stream_name "PARA_JOURNAL"
  @record_subject "para.journal.req"
  @max_age_ns 2_592_000_000_000

  @doc "The stream this module owns, for tests and operators."
  def stream_name, do: @stream_name

  @doc "The subject journal entries are published to."
  def record_subject, do: @record_subject

  @doc """
  Create the stream if it does not exist. Idempotent; safe on every connect.

  Returns `:ok` or `{:error, reason}` — never raises, because a bot that can
  serve requests without a journal should keep serving them.
  """
  @spec ensure(pid() | atom() | nil) :: :ok | {:error, term()}
  def ensure(nil), do: {:error, :not_connected}

  def ensure(conn) do
    JetStream.ensure_stream(conn, @stream_name, ["para.journal.>"],
      max_age: @max_age_ns,
      max_msgs: 200_000,
      storage: :file
    )
  end

  @doc """
  Store one request. Best effort: the result is for logging, not for gating.
  """
  @spec record(pid() | atom() | nil, String.t(), iodata(), keyword()) ::
          :ok | {:error, term()}
  def record(conn, topic, body, opts \\ [])

  def record(nil, _topic, _body, _opts), do: {:error, :not_connected}

  def record(conn, topic, body, opts) do
    headers = headers(topic, opts)

    # Gnat.pub/4 returns :ok or raises; the raise paths (dead socket, dying
    # Gnat process) are turned into {:error, reason} below so a caller can log
    # them without crashing.
    Gnat.pub(conn, @record_subject, body, headers: headers)
  rescue
    error -> {:error, error}
  catch
    :exit, reason -> {:error, {:exit, reason}}
  end

  @doc """
  The headers that make a journal entry readable later. Public so a test can
  assert on them without a broker.
  """
  def headers(topic, opts \\ []) do
    [
      {"x-para-subject", topic},
      {"x-para-reply-to", to_string(Keyword.get(opts, :reply_to, ""))},
      {"x-para-node", to_string(Keyword.get(opts, :node, node_label()))},
      {"x-para-at",
       Keyword.get_lazy(opts, :at, fn -> DateTime.utc_now() |> DateTime.to_iso8601() end)}
    ]
  end

  defp node_label do
    case System.get_env("PARA_SYSTEM_NODE") do
      nil -> "unknown"
      "" -> "unknown"
      node -> node
    end
  end
end
