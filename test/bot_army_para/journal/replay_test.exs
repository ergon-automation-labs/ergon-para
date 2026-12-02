defmodule BotArmyPara.Journal.ReplayTest do
  use ExUnit.Case, async: true

  alias BotArmyPara.Journal.Replay

  defp entry(subject, body, opts \\ []) do
    headers =
      [{"x-para-subject", subject}]
      |> maybe("x-para-reply-to", Keyword.get(opts, :reply_to))
      |> maybe("x-para-node", Keyword.get(opts, :node))

    %{
      topic: "para.journal.req",
      body: body,
      reply_to: Keyword.get(opts, :ack_subject, "$JS.ACK.PARA_JOURNAL.para_worker.1.42.1.0.0"),
      headers: headers
    }
  end

  defp maybe(headers, key, nil), do: headers
  defp maybe(headers, key, value), do: [{key, value} | headers]

  describe "what may be applied twice" do
    test "a write of a whole file is idempotent" do
      assert Replay.replayable?("para.fs.write", ~s({"relative_path":"a.md","content":"x"}))

      assert Replay.replayable?(
               "para.fs.write",
               ~s({"relative_path":"a.md","content":"x","mode":"write"})
             )
    end

    test "an append is not, because the bytes would land twice" do
      refute Replay.replayable?(
               "para.fs.write",
               ~s({"relative_path":"a.md","content":"x","mode":"append"})
             )

      refute Replay.replayable?("para.capture.append", ~s({"text":"idea"}))
      refute Replay.replayable?("para.note.route", ~s({"text":"idea"}))
    end

    test "reads change nothing, so they are always safe to repeat" do
      for subject <-
            ~w(para.fs.read para.fs.list para.fs.search para.digest.generate para.system.config para.auth.get_write_token) do
        assert Replay.replayable?(subject, "{}"), subject
      end
    end

    test "unknown is not idempotent until proven otherwise" do
      refute Replay.replayable?("para.something.new", "{}")
      assert Replay.replayable?("para.fs.write.air", ~s({"content":"x"}))
    end

    test "a body that will not decode is refused rather than guessed at" do
      refute Replay.replayable?("para.fs.write", "not json")
      refute Replay.replayable?("para.fs.write", nil)
    end
  end

  describe "rebuilding the request" do
    test "the caller's inbox comes from the header, not from the ack subject" do
      request =
        Replay.request(entry("para.fs.write", ~s({"content":"x"}), reply_to: "_INBOX.caller"))

      assert request.topic == "para.fs.write"
      assert request.body == ~s({"content":"x"})
      assert request.reply_to == "_INBOX.caller"
    end

    test "an entry whose caller already left is still replayable, with nobody to answer" do
      assert %{reply_to: nil} = Replay.request(entry("para.fs.write", "{}"))
      assert %{reply_to: nil} = Replay.request(entry("para.fs.write", "{}", reply_to: ""))
    end

    test "an entry with no subject cannot be replayed" do
      msg = %{topic: "para.journal.req", body: "{}", reply_to: "x", headers: []}
      assert Replay.request(msg) == nil
    end
  end

  describe "the queue wiring" do
    test "the delivery subject does not live inside the stream it drains" do
      # NATS refuses a consumer whose deliver subject matches its stream
      # (err_code 10081, "deliver subject forms a cycle"): the worker would feed
      # itself. This shipped once; the assertion is here so it cannot again.
      deliver = BotArmyPara.Journal.Worker.deliver_subject()
      refute String.starts_with?(deliver, "para.journal.")
      assert deliver == "para.work.journal"
    end

    test "the filter is the journal's record subject, not the whole stream" do
      assert BotArmyPara.Journal.Worker.filter_subject() == BotArmyPara.Journal.record_subject()
      assert BotArmyPara.Journal.Worker.durable() == "para_worker"
    end
  end

  describe "position in the stream" do
    test "the stream sequence is read from the ack subject" do
      assert Replay.stream_seq(entry("para.fs.write", "{}")) == 42
    end

    test "a message that is not a JetStream delivery has no sequence" do
      assert Replay.stream_seq(%{reply_to: "_INBOX.x"}) == nil
      assert Replay.stream_seq(%{}) == nil
    end
  end

  describe "parking" do
    test "a parked entry says what it was, why, and where it sits in the stream" do
      payload =
        Replay.dlq_payload(
          entry("para.capture.append", ~s({"text":"hi"}), reply_to: "_INBOX.c"),
          "not idempotent"
        )

      assert payload["subject"] == "para.capture.append"
      assert payload["reply_to"] == "_INBOX.c"
      assert payload["reason"] == "not idempotent"
      assert payload["stream_seq"] == 42
      assert payload["bytes"] == 13
      assert payload["parked_by"] == "para"
      assert {:ok, _, _} = DateTime.from_iso8601(payload["at"])
    end
  end
end
