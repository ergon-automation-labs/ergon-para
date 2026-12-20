defmodule BotArmyPara.HandheldTest do
  # The door the tablet's fleet block presses. Every refusal here is a press that
  # did nothing, so each one has to say which press and why.
  use ExUnit.Case, async: false

  alias BotArmyPara.Handheld

  # A fake that answers the shape the real verb answers, refusal included: the
  # real `nova.sh spare --json` prints one JSON line and exits 0, and the real
  # `parked --json` prints `{"parked":false}` when there is no file.
  defp fake_verb(calls) do
    fn _script, args, _timeout ->
      # The verb runs in its own process, so the reporter must be the caller's
      # pid, not `self()`.
      send(calls, {:ran, args})

      case args do
        ["spare", "--json"] ->
          {~s({"service":"on","tailnet":"up","agent":"on"}\n), 0}

        ["parked", "--json"] ->
          {~s({"parked":false}\n), 0}

        ["toggle", "off"] ->
          {"▸ state\nservice off\ntailnet up\nagent off\n", 0}

        ["park", "2027-01-05", "traveling"] ->
          {"✓ parked nova,deck until 2027-01-05 (traveling)\n", 0}

        other ->
          send(calls, {:unexpected, other})
          {"", 1}
      end
    end
  end

  # Reads do not go through the server (a read must not queue behind a running
  # verb), so the seam they use is the application env.
  defp start(calls), do: start_with(fake_verb(calls))

  defp start_with(exec) do
    Application.put_env(:bot_army_para, :handheld_exec, exec)
    on_exit(fn -> Application.delete_env(:bot_army_para, :handheld_exec) end)
    start_supervised!(Handheld)
  end

  describe "read/1" do
    test "reports both switches, each from the thing that owns it" do
      start(self())
      state = Handheld.read()

      assert state["ok"] == true
      assert [nova, travel] = state["switches"]
      assert nova["name"] == "nova"
      assert nova["state"] == "on"
      assert nova["data"] == %{"service" => "on", "tailnet" => "up", "agent" => "on"}
      assert travel["state"] == "off"
      assert state["busy"] == nil
    end

    test "a switch that cannot be read is named, not dropped" do
      exec = fn
        _script, ["spare", "--json"], _timeout -> {"bash: nova.sh: not found\n", 127}
        _script, ["parked", "--json"], _timeout -> {~s({"parked":true,"until":"2027-01-05"}), 0}
      end

      start_with(exec)
      [nova, travel] = Handheld.read()["switches"]

      assert nova["known"] == false
      assert nova["state"] == "unknown"
      assert nova["error"] =~ "exited 127"
      assert travel["state"] == "parked until 2027-01-05"
    end
  end

  describe "validate/3" do
    test "names the switches it has when asked for one it does not" do
      assert {:error, :unknown_switch, message} = Handheld.validate("oven", "on", [])
      assert message =~ "nova, travel"
    end

    test "names the actions a switch has" do
      assert {:error, :unknown_action, message} = Handheld.validate("travel", "toggle", [])
      assert message =~ "park, unpark"
    end

    test "a park without a day to come back is missing a field, not defaulted" do
      assert {:error, :missing_fields, message, "until"} = Handheld.validate("travel", "park", [])
      assert message =~ "until"
    end

    test "a date that is not real is refused, not normalised" do
      assert {:error, :bad_date, message} =
               Handheld.validate("travel", "park", until: "2027-02-31")

      assert message =~ "2027-02-31"
    end

    test "nova toggle needs no field and says what it will do" do
      assert {:ok, "nova", "toggle", ["toggle"], note} = Handheld.validate("nova", "toggle", [])
      assert note =~ "spare capacity"
    end
  end

  describe "switch/3" do
    test "accepts at once and reports the verb's own last lines afterwards" do
      start(self())

      assert {:ok, running} = Handheld.switch("nova", "off")
      assert running["action"] == "off"

      assert_receive {:ran, ["toggle", "off"]}, 2_000
      # The verb runs off the server's process; the state catches up.
      Process.sleep(100)
      last = Handheld.last()
      assert last["switch"] == "nova"
      assert last["ok"] == true
      assert Enum.any?(last["lines"], &(&1 == "service off"))
      assert Handheld.busy() == nil
    end

    test "a second press while the first is running is refused, naming the first" do
      # A verb that never returns, so the first press is still running.
      slow = fn _script, _args, _timeout ->
        receive do
          :never -> {"", 0}
        end
      end

      start_with(slow)

      assert {:ok, _} = Handheld.switch("nova", "on")
      assert {:error, :already_running, message} = Handheld.switch("travel", "unpark")
      assert message =~ "nova/on"
      assert message =~ "one press at a time"
    end

    test "a refused press starts nothing" do
      start(self())

      assert {:error, :missing_fields, _message, "until"} =
               Handheld.switch("travel", "park", [])

      refute_receive {:ran, _}, 200
    end

    test "a park passes the day and the reason through as the verb's arguments" do
      start(self())

      assert {:ok, _} =
               Handheld.switch("travel", "park", until: "2027-01-05", reason: "traveling")

      assert_receive {:ran, ["park", "2027-01-05", "traveling"]}, 2_000
    end
  end
end

defmodule BotArmyPara.HandheldDoorTest do
  # The row is the contract: a real request body in, the reply a caller reads out.
  use ExUnit.Case, async: false

  alias BotArmyPara.Handheld
  alias BotArmyPara.NATS.Consumer

  setup do
    Application.put_env(:bot_army_para, :handheld_exec, fn _s, args, _t ->
      case args do
        ["spare", "--json"] -> {~s({"service":"off","tailnet":"up","agent":"off"}), 0}
        ["parked", "--json"] -> {~s({"parked":false}), 0}
        _ -> {"", 0}
      end
    end)

    on_exit(fn -> Application.delete_env(:bot_army_para, :handheld_exec) end)
    start_supervised!(Handheld)
    :ok
  end

  # The reply crosses the bus as JSON text; a caller decodes it. Asserting on a map
  # the handler never produced would test the test.
  defp door(body), do: body |> Consumer.handheld_switch_reply() |> Jason.decode!()

  test "state answers both switches, in one row each, with the verb's own words" do
    reply = Consumer.handheld_state_reply() |> Jason.decode!()
    # `Reply.ok/1` carries the payload under `data`, which is what a caller reads.
    state = reply["data"]

    assert reply["ok"] == true
    assert Enum.map(state["switches"], & &1["name"]) == ["nova", "travel"]
    assert Enum.map(state["switches"], & &1["state"]) == ["off", "off"]
    assert state["busy"] == nil
  end

  test "a body with no action is missing_fields, and names the field" do
    reply = door(~s({"switch":"nova"}))

    assert reply["ok"] == false
    assert reply["code"] == "missing_fields"
    assert reply["missing"] == ["action"]
    assert reply["origin"]
  end

  test "a park with no day to come back is missing_fields on until" do
    reply = door(~s({"switch":"travel","action":"park"}))

    assert reply["code"] == "missing_fields"
    assert reply["missing"] == ["until"]
    assert reply["error"] =~ "until"
  end

  test "a date that is not real is refused with the date in the message" do
    reply = door(~s({"switch":"travel","action":"park","until":"2027-02-31"}))

    assert reply["code"] == "bad_date"
    assert reply["error"] =~ "2027-02-31"
  end

  test "a switch this door does not have is named, not ignored" do
    reply = door(~s({"switch":"oven","action":"on"}))

    assert reply["code"] == "unknown_switch"
    assert reply["error"] =~ "nova, travel"
  end

  test "body that is not JSON is a validation error, not a crash" do
    assert door("not json")["code"] == "validation_error"
  end
end

defmodule BotArmyPara.HandheldRealShellTest do
  # The suite above fakes the seam, so it cannot catch a seam that is wrong. This
  # one runs a real script through the real path: the first live call failed with
  # `invalid option :timeout` — System.cmd has no timeout, and a fake never says so.
  use ExUnit.Case, async: false

  alias BotArmyPara.Handheld

  setup do
    dir = System.tmp_dir!()
    id = System.unique_integer([:positive])
    fast = Path.join(dir, "handheld-ok-#{id}.sh")
    slow = Path.join(dir, "handheld-slow-#{id}.sh")

    File.write!(fast, """
    #!/bin/bash
    echo '{"service":"on","parked":false}'
    """)

    File.write!(slow, """
    #!/bin/bash
    sleep 5
    echo '{"service":"on","parked":false}'
    """)

    on_exit(fn ->
      File.rm(fast)
      File.rm(slow)
    end)

    start_supervised!(Handheld)
    {:ok, fast: fast, slow: slow}
  end

  test "the real shell path answers inside its deadline", %{fast: fast} do
    state = Handheld.read(script: fast)

    assert Enum.all?(state["switches"], & &1["known"]), inspect(state["switches"])
    assert Enum.map(state["switches"], & &1["state"]) == ["on", "off"]
  end

  test "a script that overruns says timeout, and does not wait for it", %{slow: slow} do
    {micros, state} = :timer.tc(fn -> Handheld.read(script: slow, read_timeout: 200) end)

    assert Enum.all?(state["switches"], &(&1["known"] == false))
    assert Enum.all?(state["switches"], &(&1["error"] =~ "timeout"))
    assert micros < 3_000_000
  end
end
