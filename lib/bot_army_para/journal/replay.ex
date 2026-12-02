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

  A non-replayable entry is not dropped silently: it goes to `dlq.para` with the
  reason, so a human can apply it by hand. "Lost" and "parked with an address"
  are different failures, and only the first one is invisible.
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

  @doc "The `dlq.para` payload for an entry that will not be replayed."
  def dlq_payload(msg, reason) do
    request = request(msg) || %{topic: nil, reply_to: nil}

    %{
      "reason" => to_string(reason),
      "subject" => request.topic,
      "reply_to" => request.reply_to,
      "stream_seq" => stream_seq(msg),
      "bytes" => byte_size(msg.body || ""),
      "at" => DateTime.utc_now() |> DateTime.to_iso8601(),
      "parked_by" => "para"
    }
  end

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
