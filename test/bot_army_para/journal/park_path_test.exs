defmodule BotArmyPara.Journal.ParkPathTest do
  @moduledoc """
  The drill the draft promised: a handler that fails on purpose, driven through
  the real ack/nack/park code, all five deliveries, and observed landing on
  `para.journal.parked` with its body.

  The transport is the only thing faked. `run/2`, `execute/2`, `fail/4` and
  `park/3` are the shipped functions, and the handler is swapped through the
  same seam a test would use to inject any failure.
  """
  use ExUnit.Case, async: false

  alias BotArmyPara.Journal.Worker

  @park_subject "para.journal.parked"
  @max_deliver 5

  defmodule FakeConn do
    @moduledoc false
    # Stands in for the Gnat connection: it records what the worker published and
    # answers `:ok`, which is all `Gnat.pub/4` asks of a connection.
    use GenServer

    def start_link(parent), do: GenServer.start_link(__MODULE__, parent)

    @impl true
    def init(parent), do: {:ok, parent}

    @impl true
    def handle_call({:pub, topic, payload, _opts}, _from, parent) do
      send(parent, {:published, topic, payload})
      {:reply, :ok, parent}
    end
  end

  setup do
    parent = self()
    conn = start_supervised!({FakeConn, parent})

    start_supervised!(
      {Task.Supervisor, name: BotArmyPara.RequestTaskSupervisor, max_children: 50}
    )

    on_exit(fn -> Application.delete_env(:bot_army_para, :request_runner) end)

    {:ok, conn: conn}
  end

  defp entry(delivery, opts \\ []) do
    %{
      topic: "para.journal.req",
      body: ~s({"relative_path":"lessons/drill.md","content":"x"}),
      headers: [{"x-para-subject", Keyword.get(opts, :subject, "para.fs.write")}],
      reply_to: "$JS.ACK.PARA_JOURNAL.para_worker.#{delivery}.42.#{delivery}.0.0",
      gnat: Keyword.fetch!(opts, :conn)
    }
  end

  defp deliver(conn, delivery, opts \\ []) do
    Worker.handle_entry(entry(delivery, Keyword.put(opts, :conn, conn)), conn)
  end

  # The worker runs every entry in a task, so the publish arrives asynchronously.
  defp published(match_topic) do
    receive do
      {:published, ^match_topic, payload} -> payload
      {:published, _other, _payload} -> published(match_topic)
    after
      2_000 -> flunk("nothing published to #{match_topic}")
    end
  end

  defp failing(conn) do
    Application.put_env(:bot_army_para, :request_runner, fn _request, _conn ->
      {:error, :handler_exploded}
    end)

    conn
  end

  describe "a handler that fails every time" do
    test "nacks the first four deliveries and parks the fifth", %{conn: conn} do
      failing(conn)

      for delivery <- 1..(@max_deliver - 1) do
        deliver(conn, delivery)
        assert published(entry(delivery, conn: conn).reply_to) == "-NAK"
      end

      last = entry(@max_deliver, conn: conn)
      deliver(conn, @max_deliver)
      parked = published(@park_subject)

      assert {:ok, payload} = Jason.decode(parked)
      assert payload["subject"] == "para.fs.write"
      assert payload["reason"] =~ "failed on delivery 5 of 5"
      assert payload["reason"] =~ "handler_exploded"
      assert payload["delivery_count"] == @max_deliver
      assert payload["body"] == last.body
      assert payload["stream_seq"] == 42
      assert payload["parked_by"] == "para"

      # Parked and then acked: the entry stops being pending, and the notice is
      # what is left of it.
      assert published(last.reply_to) == ""
    end

    test "the first delivery is never judged, even when the handler fails", %{conn: conn} do
      failing(conn)

      deliver(conn, 1)
      assert published(entry(1, conn: conn).reply_to) == "-NAK"
    end
  end

  describe "a handler that works" do
    test "the fifth delivery acks instead of parking", %{conn: conn} do
      Application.put_env(:bot_army_para, :request_runner, fn _request, _conn -> :ok end)

      last = entry(@max_deliver, conn: conn)
      deliver(conn, @max_deliver)

      assert published(last.reply_to) == ""
      refute_received {:published, @park_subject, _}
    end
  end

  describe "a non-idempotent subject" do
    test "is parked on its second delivery, before it can be applied twice", %{conn: conn} do
      Application.put_env(:bot_army_para, :request_runner, fn _request, _conn -> :ok end)

      deliver(conn, 2, subject: "para.capture.append")
      parked = published(@park_subject)

      assert {:ok, payload} = Jason.decode(parked)
      assert payload["reason"] =~ "non-idempotent"
      assert payload["subject"] == "para.capture.append"
    end
  end
end
