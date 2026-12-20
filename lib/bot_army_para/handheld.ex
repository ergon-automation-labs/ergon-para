defmodule BotArmyPara.Handheld do
  @moduledoc """
  The handheld switches — `para.handheld.state` and `para.handheld.switch` — and why
  they live in *this* bot.

  Two switches exist, and each is one verb plus one read:

  | switch   | reads                                    | presses            |
  | -------- | ---------------------------------------- | ------------------ |
  | `nova`   | the device (`nova.sh spare --json`)       | `toggle [on\\|off]` |
  | `travel` | a file (`nova.sh parked --json`)          | `park` / `unpark`  |

  Neither is inferred from the other. A device that is not answering and an absence
  we declared are different facts, and a surface that guesses one from the other
  tells a person the wrong story about their own house.

  ## Why the door is not under `ops.`

  `ops.>` is a JetStream stream (`BUILD_HISTORY`, thirty-day retention) for events
  nobody waits on. A request published there is *stored* and then delivered to
  subscribers as a stored copy — without the caller's reply inbox — so the door
  receives a message that has nowhere to answer and the caller reads a stream ack
  instead of a reply. Measured 2026-12-20: `ops.handheld.state` took 347 µs of
  BUILD_HISTORY and never answered; the same door under `para.` answered on the
  first try. So `ops.*` carries events (a park, a census), and doors live in the
  bot's own namespace.

  ## Why the door is here and not in sre

  The switches are facts about abby's machine: driving a USB device needs
  `adb` talking to *her* adb server (one server per host, and it refuses clients
  from another uid), and the Termux path types into a terminal that belongs to her
  session. sre runs as `bot_army` on air; its `adb` would either refuse to talk to
  the running server or fight it for the device. This bot is the only one on air
  that runs as `abby`, so it is the only one that can honestly promise the switch
  works. The subject namespace is the answering bot's, not the subject matter's.

  ## Accept, then poll

  A press that starts the model server types into Termux and covers the device's
  screen for ~20 s, and stopping a dozed VPN can take a minute more. A request
  door that held the caller for two minutes would be a door the tablet cannot
  use, so `switch/3` accepts and returns at once; `para.handheld.state` is the
  truth afterwards, and it reports `busy` while a verb runs and `last` (the verb's
  own last lines, and whether it exited 0) when one has finished. A caller never
  has to guess why a press did nothing.

  ## The verbs are the source of truth

  Nothing here reimplements the switch. `tools/llm-launcher/nova/nova.sh` is the
  one implementation, shared with `make nova-toggle` and the macropad, so the
  three cannot drift. This module's job is to validate what was asked, run it,
  and say what happened.
  """

  use GenServer

  require Logger

  @switches ~w(nova travel)
  @actions %{
    "nova" => ~w(on off toggle),
    "travel" => ~w(park unpark)
  }

  # Two switches, one at a time. Two `toggle` presses 200 ms apart would start the
  # server twice and race the second `adb` against the first one's Termux typing —
  # the one case where "just do it again" makes it worse.
  @switch_call_timeout 5_000
  @read_timeout 20_000
  @verb_timeout_ms 300_000
  @max_note 400

  # --- reads -------------------------------------------------------------

  @doc """
  Both switches, as a surface should draw them.

  `lines` are the verb's own lines, because a surface that re-words the state of a
  device ends up describing something else. `data` is the JSON the verb printed,
  for a caller that wants fields rather than sentences.
  """
  def read(opts \\ []) do
    nova = read_switch("nova", ["spare", "--json"], opts)
    travel = read_switch("travel", ["parked", "--json"], opts)

    %{
      "ok" => true,
      "switches" => [nova, travel],
      "busy" => busy(),
      "last" => last()
    }
  end

  defp read_switch(name, args, opts) do
    case run(args, Keyword.get(opts, :read_timeout, @read_timeout), opts) do
      {out, 0} ->
        case decode(out) do
          {:ok, data} ->
            %{
              "name" => name,
              "known" => true,
              "state" => state_of(name, data),
              "lines" => lines(out),
              "data" => data
            }

          :error ->
            %{
              "name" => name,
              "known" => false,
              "state" => "unknown",
              "lines" => lines(out),
              "error" => "the verb printed something that is not JSON"
            }
        end

      # `{:error, reason}` is also a two-tuple, so it is matched first: when it
      # was second, a failed run matched `{out, status}` and interpolated an
      # exception struct, which raised instead of reporting.
      {:error, reason} ->
        %{
          "name" => name,
          "known" => false,
          "state" => "unknown",
          "lines" => [],
          "error" => inspect(reason)
        }

      {out, status} ->
        %{
          "name" => name,
          "known" => false,
          "state" => "unknown",
          "lines" => lines(out),
          "error" => "#{name} read exited #{status}"
        }
    end
  end

  defp state_of("nova", %{"service" => service}), do: service
  defp state_of("travel", %{"parked" => true} = data), do: "parked until #{data["until"]}"
  defp state_of("travel", %{"parked" => false}), do: "off"
  defp state_of(_name, _data), do: "unknown"

  # --- switches ----------------------------------------------------------

  @doc """
  Ask for one switch change. Answers as soon as the work is started.

  The reply says what was accepted and what it will do to the room — starting the
  server takes the device's screen for ~20 s, and a caller that is not told that
  will read the silence as a failure.
  """
  def switch(name, action, opts \\ []) do
    # A refusal is decided before the server is asked, so a bad request never
    # queues behind a verb — and the refusals stay true even if the server is down.
    with {:ok, name, action, args, note} <- validate(name, action, opts) do
      GenServer.call(__MODULE__, {:run, name, action, args, note}, @switch_call_timeout)
    end
  end

  @doc "What is running right now, or nil."
  def busy, do: GenServer.call(__MODULE__, :busy, @switch_call_timeout)

  @doc "The last finished switch, or nil."
  def last, do: GenServer.call(__MODULE__, :last, @switch_call_timeout)

  # --- validation --------------------------------------------------------

  @doc """
  What the door refuses, and in the words of the thing it refused.

  Pure, so the refusals are testable without a device: an unknown switch is named,
  a missing field is listed, and a date that is not real is quoted back with what
  it would have meant (`Date.from_iso8601/1` rejects 2027-02-31, which is the
  reason the park verb also round-trips through `date(1)` — a shape check alone
  lets a typo become a park nobody notices until it expires wrong).
  """
  def validate(name, action, opts) do
    with {:ok, name} <- known_switch(name),
         {:ok, action} <- known_action(name, action) do
      case {name, action} do
        {"nova", "toggle"} ->
          {:ok, name, action, ["toggle"], "flips the spare capacity"}

        {"nova", state} ->
          {:ok, name, action, ["toggle", state], "turns the spare capacity #{state}"}

        {"travel", "unpark"} ->
          {:ok, name, action, ["unpark"], "clears the declared absence"}

        {"travel", "park"} ->
          park(name, action, opts)
      end
    end
  end

  defp park(name, action, opts) do
    with {:ok, until} <- until_date(Keyword.get(opts, :until)),
         {:ok, reason} <- text(Keyword.get(opts, :reason), "traveling") do
      {:ok, name, action, ["park", until, reason],
       "declares the handhelds away until #{until} (#{reason})"}
    end
  end

  defp known_switch(name) when name in @switches, do: {:ok, name}

  defp known_switch(name) do
    {:error, :unknown_switch,
     "#{inspect(name)} is not a switch; this door has #{Enum.join(@switches, ", ")}"}
  end

  defp known_action(name, action) do
    if action in Map.get(@actions, name, []) do
      {:ok, action}
    else
      refusal(name, action)
    end
  end

  defp refusal(name, action) do
    {:error, :unknown_action,
     "#{inspect(action)} is not an action for #{name}; it has #{Enum.join(@actions[name], ", ")}"}
  end

  # A park with no end is a forgotten outage, so the field is required rather
  # than defaulted: a default would be this bot deciding when someone comes home.
  defp until_date(nil),
    do: {:error, :missing_fields, "travel park needs until (YYYY-MM-DD)", "until"}

  defp until_date(until) when is_binary(until) do
    case Date.from_iso8601(String.trim(until)) do
      {:ok, date} -> {:ok, Date.to_iso8601(date)}
      {:error, _} -> {:error, :bad_date, "#{inspect(until)} is not a real date (YYYY-MM-DD)"}
    end
  end

  defp until_date(other), do: {:error, :bad_date, "#{inspect(other)} is not a date string"}

  defp text(nil, default), do: {:ok, default}

  defp text(value, _default) when is_binary(value) do
    case String.trim(value) do
      "" -> {:ok, "unspecified"}
      trimmed -> {:ok, String.slice(trimmed, 0, 120)}
    end
  end

  defp text(_other, _default), do: {:ok, "unspecified"}

  # --- server ------------------------------------------------------------

  def start_link(opts \\ []), do: GenServer.start_link(__MODULE__, opts, name: __MODULE__)

  @impl true
  def init(opts) do
    # Started in test as `start_supervised!({Handheld, exec: fn ... end})`; in the
    # running bot the default is the real shell.
    {:ok, %{running: nil, last: nil, opts: opts}}
  end

  @impl true
  def handle_call(:busy, _from, state), do: {:reply, public(state.running), state}
  def handle_call(:last, _from, state), do: {:reply, state.last, state}

  @impl true
  def handle_call({:run, _name, _action, _args, _note}, _from, %{running: running})
      when running != nil do
    {:reply, {:error, :already_running, running_message(running)}, %{running: running}}
  end

  def handle_call({:run, name, action, args, note}, _from, state) do
    running = %{
      "switch" => name,
      "action" => action,
      "note" => note,
      "started_at" => now()
    }

    state = %{state | running: running}
    spawn_verb(args, state)
    {:reply, {:ok, running}, state}
  end

  defp spawn_verb(args, state) do
    server = self()
    opts = state.opts
    timeout = Keyword.get(opts, :verb_timeout, @verb_timeout_ms)

    {_pid, _ref} =
      spawn_monitor(fn ->
        result = run(args, timeout, opts)
        send(server, {:verb_done, result})
      end)

    :ok
  end

  @impl true
  def handle_info({:verb_done, result}, state) do
    case state.running do
      nil ->
        {:noreply, state}

      running ->
        done = finish(running, result)

        Logger.info(
          "handheld #{running["switch"]}/#{running["action"]} -> #{inspect(done["ok"])}"
        )

        {:noreply, %{state | running: nil, last: done}}
    end
  end

  # A verb process that died before reporting is a press that did not happen, and
  # the caller must not be left watching a `busy` that will never clear.
  def handle_info({:DOWN, _ref, :process, _pid, reason}, state) do
    case state.running do
      nil ->
        {:noreply, state}

      running ->
        done = finish(running, {:error, reason})

        Logger.warning(
          "handheld #{running["switch"]}/#{running["action"]} died: #{inspect(reason)}"
        )

        {:noreply, %{state | running: nil, last: done}}
    end
  end

  defp finish(running, {out, status}) do
    Map.merge(running, %{
      "ok" => status == 0,
      "status" => status,
      "lines" => lines(out),
      "finished_at" => now()
    })
  end

  defp finish(running, {:error, reason}) do
    Map.merge(running, %{
      "ok" => false,
      "status" => nil,
      "lines" => [],
      "error" => inspect(reason),
      "finished_at" => now()
    })
  end

  defp public(nil), do: nil
  defp public(running), do: running

  defp running_message(running) do
    "#{running["switch"]}/#{running["action"]} is still running (started #{running["started_at"]})" <>
      " — read para.handheld.state; one press at a time, or two adb sessions fight for the device"
  end

  # --- shell -------------------------------------------------------------

  defp run(args, timeout, opts) do
    exec = Keyword.get(opts, :exec, exec())
    exec.(script(opts), args, timeout)
  end

  defp exec do
    Application.get_env(:bot_army_para, :handheld_exec, &system_cmd/3)
  end

  defp script(opts) do
    Keyword.get_lazy(opts, :script, fn ->
      Application.get_env(:bot_army_para, :handheld_script, default_script())
    end)
  end

  @doc "Where the switches live when nothing says otherwise (the release is on air)."
  def default_script do
    System.get_env("HANDHELD_SCRIPT") ||
      Path.expand("~/code/elixir_bots/tools/llm-launcher/nova/nova.sh")
  end

  # `System.cmd/3` has no `:timeout` — it raises ArgumentError on one, which is how
  # this read failed on its first live call (`invalid option :timeout`) while the
  # test suite passed, because the suite's fake never reached System.cmd. The
  # deadline is therefore a Task's, and the seam keeps System.cmd's shape: a
  # `{out, status}` tuple, or `{:error, reason}`.
  defp system_cmd(script, args, timeout) do
    task =
      Task.async(fn ->
        System.cmd("bash", [script | args],
          stderr_to_stdout: true,
          env: [{"NOVA_ALLOW_UI", System.get_env("NOVA_ALLOW_UI", "0")}]
        )
      end)

    case Task.yield(task, timeout) || Task.shutdown(task, :brutal_kill) do
      {:ok, result} -> result
      {:exit, reason} -> {:error, reason}
      nil -> {:error, {:timeout, timeout}}
    end
  rescue
    e -> {:error, e}
  end

  # --- helpers -----------------------------------------------------------

  defp decode(out) do
    case out |> String.split("\n") |> Enum.filter(&String.starts_with?(&1, "{")) |> List.last() do
      nil ->
        :error

      line ->
        case Jason.decode(line) do
          {:ok, data} when is_map(data) -> {:ok, data}
          _ -> :error
        end
    end
  end

  # A surface gets the verb's own words, capped: a toggle that printed a stack
  # trace should not push the state past what a tile can show.
  defp lines(out) do
    out
    |> to_string()
    |> String.split("\n")
    |> Enum.map(&String.trim/1)
    |> Enum.reject(&(&1 == ""))
    |> Enum.take(-6)
    |> Enum.map(&String.slice(&1, 0, @max_note))
  end

  defp now, do: DateTime.utc_now() |> DateTime.to_iso8601()
end
