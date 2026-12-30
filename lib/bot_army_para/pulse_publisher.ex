defmodule BotArmyPara.PulsePublisher do
  @moduledoc """
  Periodic health publisher for Para Bot.

  Two channels, aligned with `docs/SYNAPSE_CONTEXT_HYDRATION_CONTRACT.md`:

  1. **`system.health`** — lightweight liveness envelope every 30s so Synapse
     fleet views (90s staleness) stay **online** when the bot is running.
  2. **`bot.para.pulse`** — richer metrics every 30 minutes (lower NATS volume).

  Health signal rules (`health_signal/0` → pulse + heartbeat status):

  - `:nominal` — healthy
  - `:degraded` — minor issues or zero activity
  - `:critical` — errors or operational issues

  Customize `record_metric/2` and `health_signal/0` for domain-specific logic.
  """

  use GenServer
  require Logger

  # Under Synapse `system.health` stale window (90s); 30s cadence leaves margin for jitter.
  @health_interval_ms 30 * 1000
  @publish_interval_ms 30 * 60 * 1000
  @service_name "para"
  @envelope_source "bot_army_para"

  def start_link(_opts) do
    GenServer.start_link(__MODULE__, %{}, name: __MODULE__)
  end

  @impl true
  def init(_opts) do
    Logger.info("[PulsePublisher] Starting Para Bot pulse publisher")
    started_at = DateTime.utc_now() |> DateTime.truncate(:second)
    send(self(), :publish_health)
    send(self(), :publish_pulse)
    {:ok, %{started_at: started_at}}
  end

  @impl true
  def handle_info(:publish_health, state) do
    Task.start(fn ->
      publish_system_health(state)
      publish_journal_depth()
    end)

    Process.send_after(self(), :publish_health, @health_interval_ms)
    {:noreply, state}
  end

  @impl true
  def handle_info(:publish_pulse, state) do
    Task.start(fn -> publish_pulse() end)
    Process.send_after(self(), :publish_pulse, @publish_interval_ms)
    {:noreply, state}
  end

  @impl true
  def handle_cast({:record_metric, _key, _value}, state) do
    {:noreply, state}
  end

  # ============================================================================
  # Private Implementation
  # ============================================================================

  defp publish_pulse do
    signal = health_signal()

    pulse = %{
      service: @service_name,
      timestamp: DateTime.utc_now() |> DateTime.to_iso8601(),
      health: signal,
      metrics: %{}
    }

    case BotArmyLibraryRuntime.NATS.Publisher.publish("bot.#{@service_name}.pulse", pulse) do
      {:ok, _} ->
        Logger.debug("[PulsePublisher] Published pulse: #{signal}")

      {:error, reason} ->
        Logger.warning("[PulsePublisher] Failed to publish pulse: #{inspect(reason)}")
    end
  end

  defp publish_system_health(%{started_at: started_at}) do
    tenant_id =
      System.get_env("BOT_ARMY_TENANT_ID") || BotArmyLibraryRuntime.Tenant.default_tenant_id()

    signal = health_signal()

    uptime_seconds =
      DateTime.diff(DateTime.utc_now() |> DateTime.truncate(:second), started_at, :second)

    case BotArmyLibraryRuntime.SynapseHealth.publish(
           source: @envelope_source,
           service: @service_name,
           tenant_id: tenant_id,
           health_signal: signal,
           uptime_seconds: max(uptime_seconds, 0)
         ) do
      {:ok, _} ->
        Logger.debug("[PulsePublisher] Published system.health: #{signal}")

      {:error, reason} ->
        Logger.warning("[PulsePublisher] Failed to publish system.health: #{inspect(reason)}")
    end
  end

  defp publish_journal_depth do
    health = journal_health()

    payload = %{
      service: @service_name,
      signal: health[:signal] || :unknown,
      role: health[:role],
      listening: health[:listening],
      pending: get_in(health, [:stats, :pending]),
      ack_pending: get_in(health, [:stats, :ack_pending]),
      delivered: get_in(health, [:stats, :delivered]),
      ack_floor: get_in(health, [:stats, :ack_floor]),
      at: DateTime.utc_now() |> DateTime.to_iso8601()
    }

    case BotArmyLibraryRuntime.NATS.Publisher.publish("bot.#{@service_name}.journal", payload) do
      {:ok, _} ->
        :ok

      {:error, reason} ->
        Logger.warning("[PulsePublisher] journal depth publish failed: #{inspect(reason)}")
    end
  end

  # A stalled queue is the failure this bot now has to be able to report about
  # itself: writes are stored in PARA_JOURNAL and applied by the worker, so
  # "pending stopped being zero" is the difference between a healthy bot and a
  # bot that answers nothing while holding everyone's writes.
  defp journal_health do
    BotArmyPara.Journal.Worker.health()
  catch
    :exit, _ -> %{signal: :unknown, role: :unknown, listening: false, stats: nil}
  end

  defp health_signal do
    case journal_health()[:signal] do
      signal when signal in [:nominal, :degraded, :critical] -> signal
      _ -> :nominal
    end
  end
end
