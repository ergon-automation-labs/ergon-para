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
      Process.sleep(300)
      send(test_pid, :finished)
    end

    {elapsed_us, :ok} =
      :timer.tc(fn ->
        Requests.dispatch(msg(), :conn, supervisor: sup, journal: Recorder, handler: handler)
      end)

    assert elapsed_us < 100_000, "dispatch blocked for #{elapsed_us}us"
    assert_received :started
    refute_received :finished
    assert_receive :finished, 1_000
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

  test "the request is journaled with its subject, body and caller inbox", %{sup: sup} do
    test_pid = self()

    Requests.dispatch(msg("para.fs.write"), :conn,
      supervisor: sup,
      journal: Recorder,
      handler: fn _, _ -> :ok end
    )

    assert_receive {:journaled, :conn, "para.fs.write", body, "_INBOX.abc"}
    assert body =~ "relative_path"
  end

  test "a journal that errors does not stop the request", %{sup: sup} do
    test_pid = self()

    Requests.dispatch(msg(), :conn,
      supervisor: sup,
      journal: BrokenJournal,
      handler: fn _, _ -> send(test_pid, :still_ran) end
    )

    assert_receive :still_ran
  end

  test "a journal that raises does not stop the request either", %{sup: sup} do
    test_pid = self()

    Requests.dispatch(msg(), :conn,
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

  test "recording with no connection is refused quietly, not fatally" do
    assert {:error, :not_connected} = Journal.record(nil, "para.fs.write", "{}")
  end
end
