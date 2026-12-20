defmodule BotArmyPara.NATS.RequestsTest do
  use ExUnit.Case, async: true

  alias BotArmyPara.Journal
  alias BotArmyPara.NATS.Requests

  defmodule Recorder do
    @moduledoc false
    def record(conn, topic, body, opts) do
      send(opts[:owner] || self(), {:journaled, conn, topic, body, Keyword.get(opts, :reply_to)})
      opts[:result] || :ok
    end
  end

  defmodule BrokenJournal do
    @moduledoc false
    def record(_conn, _topic, _body, _opts), do: {:error, :jetstream_unavailable}
  end

  defmodule RaisingJournal do
    @moduledoc false
    def record(_conn, _topic, _body, _opts), do: raise("journal exploded")
  end

  defmodule CountingJournal do
    @moduledoc false
    def record(_conn, _topic, _body, _opts) do
      Process.put(:journal_calls, (Process.get(:journal_calls) || 0) + 1)
      {:error, :down}
    end
  end

  setup do
    sup =
      start_supervised!(
        {Task.Supervisor, name: :"requests_test_#{System.unique_integer([:positive])}"}
      )

    %{sup: sup}
  end

  defp msg(subject \\ "para.fs.list") do
    %{topic: subject, body: ~s({"relative_path":"inbox"}), reply_to: "_INBOX.abc"}
  end

  test "dispatch returns as soon as the task starts, it does not wait for the work", %{sup: sup} do
    test_pid = self()

    handler = fn _msg, _conn ->
      send(test_pid, :started)
      Process.sleep(800)
      send(test_pid, :finished)
    end

    {elapsed_us, :ok} =
      :timer.tc(fn ->
        Requests.dispatch(msg(), :conn, supervisor: sup, journal: Recorder, handler: handler)
      end)

    # 250ms against an 800ms handler: the assertion is about not waiting, not
    # about a stopwatch. The old 100ms bound flaked once in six full-suite runs
    # when the machine was busy compiling.
    assert elapsed_us < 250_000, "dispatch blocked for #{elapsed_us}us"
    # `assert_received` asks the mailbox now; a task the supervisor just started
    # may not have run yet, which flaked a full-suite run on 2026-12-20. The bound
    # above is what proves dispatch did not wait, so this can afford to wait too.
    assert_receive :started, 1_000
    refute_received :finished
    assert_receive :finished, 3_000
  end

  test "the handler still gets the message and the connection", %{sup: sup} do
    test_pid = self()

    Requests.dispatch(msg(), :the_conn,
      supervisor: sup,
      journal: Recorder,
      handler: fn m, conn -> send(test_pid, {:ran, m.topic, conn}) end
    )

    assert_receive {:ran, "para.fs.list", :the_conn}
  end

  test "a journalled write carries its subject, body and caller inbox", %{sup: sup} do
    Requests.queue(msg("para.fs.write"), :conn,
      supervisor: sup,
      journal: Recorder,
      handler: fn _, _ -> :ok end
    )

    assert_receive {:journaled, :conn, "para.fs.write", body, "_INBOX.abc"}
    assert body =~ "relative_path"
  end

  test "a read is not journalled, so the worker does not run it a second time", %{sup: sup} do
    Requests.dispatch(msg("para.fs.list"), :conn,
      supervisor: sup,
      journal: Recorder,
      handler: fn _, _ -> :ok end
    )

    refute_receive {:journaled, _, _, _, _}, 50
  end

  test "a journal that raises does not stop the write either", %{sup: sup} do
    test_pid = self()

    Requests.queue(msg("para.fs.write"), :conn,
      supervisor: sup,
      journal: RaisingJournal,
      handler: fn _, _ -> send(test_pid, :still_ran) end
    )

    assert_receive :still_ran
  end

  test "a saturated supervisor gets the caller an answer, not silence" do
    test_pid = self()
    name = :"narrow_#{System.unique_integer([:positive])}"
    start_supervised!({Task.Supervisor, name: name, max_children: 1})

    # Fill the only slot, then ask for one more.
    Task.Supervisor.start_child(name, fn -> Process.sleep(300) end)
    Process.sleep(20)

    pub = fn conn, reply_to, reply, _opts -> send(test_pid, {:replied, conn, reply_to, reply}) end

    Requests.dispatch(msg(), :conn,
      supervisor: name,
      journal: Recorder,
      handler: fn _, _ -> :ok end,
      pub: pub
    )

    assert_receive {:replied, :conn, "_INBOX.abc", reply}, 500
    assert reply =~ "unavailable"
    assert reply =~ "capacity"
  end

  test "headers say where an entry came from and when", _ do
    headers =
      Journal.headers("para.fs.write",
        reply_to: "_INBOX.x",
        node: "air",
        at: "2026-12-02T06:00:00Z"
      )

    map = Map.new(headers)

    assert map["x-para-subject"] == "para.fs.write"
    assert map["x-para-reply-to"] == "_INBOX.x"
    assert map["x-para-node"] == "air"
    assert map["x-para-at"] == "2026-12-02T06:00:00Z"
  end

  test "a journal entry never lands on the subject it came from", _ do
    refute Journal.record_subject() =~ "para.fs."
    assert Journal.record_subject() == "para.journal.req"
  end

  test "queue/3 journals a write and does not run it here", %{sup: sup} do
    test_pid = self()

    Requests.queue(msg("para.fs.write"), :conn,
      supervisor: sup,
      journal: Recorder,
      handler: fn _, _ -> send(test_pid, :ran_inline) end
    )

    assert_receive {:journaled, :conn, "para.fs.write", _body, "_INBOX.abc"}
    refute_receive :ran_inline, 50
  end

  test "queue/3 runs the write when the journal refuses it, so work is not dropped", %{sup: sup} do
    test_pid = self()

    Requests.queue(msg("para.fs.write"), :conn,
      supervisor: sup,
      journal: BrokenJournal,
      handler: fn m, _ -> send(test_pid, {:ran, m.topic}) end
    )

    assert_receive {:ran, "para.fs.write"}
  end

  test "the fallback records once, not twice", %{sup: sup} do
    Requests.queue(msg("para.fs.write"), :conn,
      supervisor: sup,
      journal: CountingJournal,
      handler: fn _, _ -> :ok end
    )

    assert Process.get(:journal_calls) == 1
  end

  test "only file-changing requests are queued" do
    assert Requests.mutating?("para.fs.write")
    assert Requests.mutating?("para.capture.append")
    assert Requests.mutating?("para.note.route")
    refute Requests.mutating?("para.fs.read")
    refute Requests.mutating?("para.fs.list")
    refute Requests.mutating?("para.fs.search")
  end

  test "recording with no connection is refused quietly, not fatally" do
    assert {:error, :not_connected} = Journal.record(nil, "para.fs.write", "{}")
  end
end
