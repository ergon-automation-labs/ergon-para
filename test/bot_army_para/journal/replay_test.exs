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

  describe "first delivery versus replay" do
    test "a first delivery of an append applies — it is the request, not a replay" do
      assert Replay.policy("para.capture.append", ~s({"text":"idea"})) == :apply
      assert Replay.policy("para.fs.write", ~s({"mode":"append","content":"x"})) == :apply
    end

    test "a redelivered append is parked instead of landing twice" do
      assert Replay.policy("para.capture.append", ~s({"text":"idea"}), 2) == :park
      assert Replay.policy("para.fs.write", ~s({"mode":"append","content":"x"}), 3) == :park
    end

    test "a redelivered idempotent write or read is applied again" do
      assert Replay.policy("para.fs.write", ~s({"content":"x"}), 2) == :apply
      assert Replay.policy("para.fs.read", "{}", 4) == :apply
    end

    test "the delivery count comes from the third field of the ack subject" do
      msg = %{reply_to: "$JS.ACK.PARA_JOURNAL.para_worker.3.42.3.0.0"}
      assert Replay.delivery_count(msg) == 3
      assert Replay.delivery_count(%{reply_to: "_INBOX.x"}) == 1
      assert Replay.delivery_count(%{}) == 1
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

    test "parked entries land inside the stream, not on a subject nobody reads" do
      # dlq.para was captured by no stream, so parking there dropped the entry —
      # which is the exact failure the park was supposed to prevent.
      park = BotArmyPara.Journal.Worker.park_subject()
      assert String.starts_with?(park, "para.journal.")
      refute park == BotArmyPara.Journal.record_subject()
    end

    test "the filter is the journal's record subject, not the whole stream" do
      assert BotArmyPara.Journal.Worker.filter_subject() == BotArmyPara.Journal.record_subject()
      assert BotArmyPara.Journal.Worker.durable() == "para_worker"
    end

    test "the durable is node-independent, so a standby resumes the same position" do
      # A per-node consumer name would give the standby its own position: on
      # failover it would either replay everything the primary already applied
      # or skip the entries the primary died holding. One shared durable means
      # the standby takes over where the primary stopped.
      durable = BotArmyPara.Journal.Worker.durable()
      refute String.ends_with?(durable, "_air")
      refute String.ends_with?(durable, "_mini")
      assert durable == "para_worker"
    end
  end

  describe "dispatch: what counts as a journal entry" do
    test "the delivery subject and the record subject are both entries" do
      # JetStream hands the message over on para.work.journal but keeps the
      # subject it was published to. Matching only one name silently dropped
      # every entry in 0.4.0-0.4.3 while the server kept redelivering it.
      assert BotArmyPara.Journal.Worker.entry_topic?(BotArmyPara.Journal.Worker.deliver_subject())
      assert BotArmyPara.Journal.Worker.entry_topic?(BotArmyPara.Journal.record_subject())
    end

    test "a diagnostics question is not an entry" do
      refute BotArmyPara.Journal.Worker.entry_topic?(
               BotArmyPara.Journal.Diagnostics.stats_subject()
             )

      refute BotArmyPara.Journal.Worker.entry_topic?(
               BotArmyPara.Journal.Diagnostics.parked_subject()
             )

      refute BotArmyPara.Journal.Worker.entry_topic?("para.fs.write")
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
      assert payload["body"] == ~s({"text":"hi"})
      assert payload["delivery_count"] == 1
      assert payload["bytes"] == 13
      assert payload["parked_by"] == "para"
      assert {:ok, _, _} = DateTime.from_iso8601(payload["at"])
    end
  end

  describe "the last delivery" do
    # The server stops redelivering at max_deliver and says nothing about it, so
    # a final failure that only nacks is a silent loss. The worker asks this
    # question before it decides between nack and park.
    test "parking is asked for on the delivery the server will not repeat" do
      refute Replay.exhausted?(1, 5)
      refute Replay.exhausted?(4, 5)
      assert Replay.exhausted?(5, 5)
    end

    test "a delivery beyond the configured limit still parks rather than waiting" do
      # A consumer reconfigured to a smaller limit must park on the delivery it
      # is given; waiting for a count it will never see is the old bug again.
      assert Replay.exhausted?(6, 5)
      assert Replay.exhausted?(4, 3)
    end
  end
end
