defmodule BotArmyPara.Journal.Replay do
  @moduledoc """
  Which journaled requests may be executed again, and how to rebuild one.

  A journal entry that was never answered is replayed by `BotArmyPara.Journal.Worker`.
  Replaying is only safe when the same request applied twice leaves the world in
  the same state as applying it once, because JetStream is at-least-once: a bot
  that dies after writing and before acknowledging gets the entry again.

  So the rule is not "retry everything" and it is not "retry nothing". It is:

  | Request | Replayed? | Why |
  | --- | --- | --- |
  | `para.fs.write` (`mode` absent or `"write"`) | yes | same path, same bytes — idempotent |
  | `para.fs.write` (`mode: "append"`) | no | the bytes would land twice |
  | `para.capture.append` | no | appending a note twice duplicates it |
  | `para.note.route` | no | routes by appending to a project log |
  | `para.fs.read` / `.list` / `.search` | yes | reads change nothing |
  | `para.digest.generate`, `para.system.config` | yes | pure reads |
  | `para.auth.get_write_token` | yes | hands out the same token |
  | anything else | no | unknown means not idempotent until proven otherwise |

  ## First delivery is not a replay

  An append is applied exactly once and never twice. The first delivery of an
  entry is the original request and runs normally — otherwise captures would
  stop working entirely, which is a worse bug than a duplicate. Only a
  *redelivery* (the server handing back an entry nobody acknowledged) is treated
  as a replay, and `policy/3` decides what that means:

  - idempotent writes and reads: apply again;
  - appends: park on `para.journal.parked` with the reason, the stream
    sequence, and the body, so the entry can be applied by hand.

  "Lost" and "parked with an address" are different failures, and only the first
  one is invisible.
  """

  @read_only ~w(
    para.fs.read
    para.fs.list
    para.fs.search
    para.digest.generate
    para.system.config
    para.auth.get_write_token
  )

  @append_only ~w(para.capture.append para.note.route)

  @doc "Requests whose effect is a file change; these go through the journal."
  def mutating?(subject) when is_binary(subject) do
    base(subject) in ["para.fs.write" | @append_only]
  end

  def mutating?(_), do: false

  @doc """
  What to do with a delivered entry.

  `delivery_count` is the server's count of how many times this entry has been
  handed out; 1 means it has never been processed before, so it is the request
  itself, not a replay.
  """
  def policy(subject, body, delivery_count \\ 1) do
    cond do
      delivery_count <= 1 -> :apply
      replayable?(subject, body) -> :apply
      true -> :park
    end
  end

  @doc """
  Can this entry be executed again without changing the result?
  """
  def replayable?(subject, body) when is_binary(subject) do
    case base(subject) do
      "para.fs.write" -> idempotent_write?(body)
      s when s in @read_only -> true
      s when s in @append_only -> false
      _ -> false
    end
  end

  def replayable?(_subject, _body), do: false

  defp idempotent_write?(body) do
    case decode(body) do
      {:ok, %{"mode" => "append"}} -> false
      {:ok, _} -> true
      :error -> false
    end
  end

  @doc """
  Rebuild the request a journaled entry stands for.

  The journal copy's own `reply_to` points at the JetStream ack inbox, so the
  caller's inbox is carried in `x-para-reply-to` instead. Without that header the
  work is still replayable — it just has nobody left to answer, which is the
  normal case after a caller times out.

  Returns `nil` when the entry does not say what it was addressed to.
  """
  def request(%{body: body} = msg) do
    headers = headers(msg)

    case headers["x-para-subject"] do
      nil ->
        nil

      subject ->
        %{
          topic: subject,
          body: body,
          reply_to: presence(headers["x-para-reply-to"]),
          headers: headers
        }
    end
  end

  def request(_), do: nil

  @doc """
  How many times the server has handed this entry out. `$JS.ACK` carries it as
  the third field; anything that is not a JetStream delivery is a first delivery.
  """
  def delivery_count(%{reply_to: "$JS.ACK." <> rest}) do
    case String.split(rest, ".") do
      [_stream, _consumer, delivered | _] ->
        case Integer.parse(delivered) do
          {n, ""} -> n
          _ -> 1
        end

      _ ->
        1
    end
  end

  def delivery_count(_), do: 1

  @doc """
  The stream sequence of a delivered JetStream message, from its ack subject
  (`$JS.ACK.<stream>.<consumer>.<delivered>.<stream_seq>.<consumer_seq>.<ts>.<pending>`).
  """
  def stream_seq(%{reply_to: "$JS.ACK." <> rest}) do
    case String.split(rest, ".") do
      [_stream, _consumer, _delivered, seq | _] ->
        case Integer.parse(seq) do
          {n, ""} -> n
          _ -> nil
        end

      _ ->
        nil
    end
  end

  def stream_seq(_), do: nil

  @doc "The parked-entry payload: what it was, why it stopped, and the body to apply."
  def dlq_payload(msg, reason) do
    request = request(msg) || %{topic: nil, reply_to: nil}

    %{
      "reason" => to_string(reason),
      "subject" => request.topic,
      "reply_to" => request.reply_to,
      "stream_seq" => stream_seq(msg),
      "delivery_count" => delivery_count(msg),
      # The body travels with the notice: a parked entry a human cannot apply is
      # just a slower loss.
      "body" => msg.body,
      "bytes" => byte_size(msg.body || ""),
      "at" => DateTime.utc_now() |> DateTime.to_iso8601(),
      "parked_by" => "para"
    }
  end

  @doc """
  Has this delivery used the last attempt the consumer will grant?

  The server stops redelivering at `max_deliver`, and nothing after that nack
  arrives at this process — so a final failure must be parked here or it is
  simply gone. `>=` rather than `==`: a consumer reconfigured with a smaller
  limit must still park on the delivery it is given, not wait for a number it
  will never see.
  """
  def exhausted?(delivery_count, max_deliver)
      when is_integer(delivery_count) and is_integer(max_deliver),
      do: delivery_count >= max_deliver

  @doc false
  def headers(%{headers: headers}) when is_list(headers) do
    Map.new(headers, fn {k, v} -> {String.downcase(to_string(k)), to_string(v)} end)
  end

  def headers(_), do: %{}

  defp base(subject) do
    subject
    |> String.replace_suffix(".air", "")
    |> String.replace_suffix(".mini", "")
  end

  defp presence(""), do: nil
  defp presence(nil), do: nil
  defp presence(value), do: value

  defp decode(body) when is_binary(body) do
    case Jason.decode(body) do
      {:ok, %{} = map} -> {:ok, map}
      _ -> :error
    end
  end

  defp decode(_), do: :error
end
