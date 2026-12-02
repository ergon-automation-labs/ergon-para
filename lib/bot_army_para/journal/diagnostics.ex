defmodule BotArmyPara.Journal.Diagnostics do
  @moduledoc """
  What the queue looks like from outside, without a broker admin shell.

  Two questions matter operationally, and both used to require someone to open a
  NATS console:

  - **Is the queue draining?** `num_pending` above zero means entries are stored
    and nobody has applied them. That is the number that would have caught the
    consumer's delivery-subject cycle and the parked-every-append regression, in
    seconds instead of in a log grep.
  - **What got parked, and can I apply it by hand?** A parked entry carries its
    body, so listing them is enough to recover one.

  Both are answered by request on subjects outside the journal stream
  (`para.diagnostics.journal` and `para.diagnostics.journal.parked`) so that
  asking does not itself become a journaled entry.
  """

  require Logger

  @stream "PARA_JOURNAL"
  @consumer "para_worker"
  @parked_subject "para.journal.parked"
  @request_timeout 2_000
  @max_parked 50
  # Enough history to find the newest parked entries without scanning a whole
  # retention window; parked writes are a rare path.
  @max_scan 200

  def stats_subject, do: "para.diagnostics.journal"
  def parked_subject, do: "para.diagnostics.journal.parked"

  @doc """
  Consumer depth: what has been delivered, what was acknowledged, what waits.

  Returns `{:error, reason}` rather than zeros when the server does not answer —
  "unknown" and "empty" are different, and printing 0 for both is how a stall
  gets missed.
  """
  def stats(conn, opts \\ []) do
    with {:ok, body} <-
           request(conn, "$JS.API.CONSUMER.INFO.#{@stream}.#{@consumer}", %{}, opts) do
      consumer =
        case Jason.decode(body) do
          {:ok, %{"error" => error}} -> {:error, error}
          {:ok, map} -> {:ok, map}
          _ -> {:error, :unparseable}
        end

      case consumer do
        {:error, reason} ->
          {:error, reason}

        {:ok, info} ->
          {:ok,
           %{
             pending: info["num_pending"],
             ack_pending: info["num_ack_pending"],
             ack_floor: get_in(info, ["ack_floor", "stream_seq"]),
             delivered: get_in(info, ["delivered", "stream_seq"]),
             waiting: get_in(info, ["num_waiting"]),
             at: DateTime.utc_now() |> DateTime.to_iso8601()
           }}
      end
    end
  end

  @doc """
  Parked entries, newest first. `limit` is clamped to #{@max_parked}.

  Walks the stream with `next_by_subj`, which is a read: nothing is acknowledged
  or deleted, so listing is always safe.
  """
  def parked(conn, limit \\ 5, opts \\ []) do
    limit = clamp_limit(limit)

    # Walk forward (that is the only direction `next_by_subj` goes), then keep
    # the newest: an operator asking for the last few parked writes wants the
    # recent ones, not the first ones ever parked.
    with {:ok, entries} <- walk(conn, 1, [], @max_scan, opts) do
      {:ok, Enum.take(entries, limit)}
    end
  end

  @doc false
  def clamp_limit(limit), do: limit |> to_int(5) |> max(1) |> min(@max_parked)

  defp walk(_conn, _seq, acc, limit, _opts) when length(acc) >= limit, do: {:ok, acc}

  defp walk(conn, seq, acc, limit, opts) do
    case request(
           conn,
           "$JS.API.STREAM.MSG.GET.#{@stream}",
           %{seq: seq, next_by_subj: @parked_subject},
           opts
         ) do
      {:ok, body} ->
        case Jason.decode(body) do
          {:ok, %{"message" => %{"seq" => next_seq} = message}} ->
            walk(conn, next_seq + 1, [normalize_entry(message) | acc], limit, opts)

          # No further message on that subject: the list is complete.
          _ ->
            {:ok, acc}
        end

      {:error, :timeout} ->
        {:error, :timeout}

      {:error, reason} ->
        {:error, reason}
    end
  end

  @doc false
  def normalize_entry(message) do
    decoded =
      case Jason.decode(decode64(message["data"])) do
        {:ok, map} -> map
        _ -> %{}
      end

    %{
      seq: message["seq"],
      at: decoded["at"],
      subject: decoded["subject"],
      reason: decoded["reason"],
      delivery_count: decoded["delivery_count"],
      stream_seq: decoded["stream_seq"],
      body: decoded["body"]
    }
  end

  defp request(conn, subject, payload, opts) do
    requester = Keyword.get(opts, :requester, &Gnat.request/4)

    case requester.(conn, subject, Jason.encode!(payload), receive_timeout: @request_timeout) do
      {:ok, %{body: body}} -> {:ok, body}
      {:error, :timeout} -> {:error, :timeout}
      {:error, reason} -> {:error, reason}
    end
  rescue
    error ->
      Logger.warning("journal diagnostics request failed: #{inspect(error)}")
      {:error, error}
  catch
    :exit, reason -> {:error, reason}
  end

  defp decode64(nil), do: ""

  defp decode64(binary) do
    case Base.decode64(binary) do
      {:ok, text} -> text
      :error -> ""
    end
  end

  defp to_int(value, _default) when is_integer(value), do: value

  defp to_int(value, default) when is_binary(value) do
    case Integer.parse(value) do
      {n, _} -> n
      _ -> default
    end
  end

  defp to_int(_value, default), do: default
end
