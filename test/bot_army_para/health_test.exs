defmodule BotArmyPara.HealthTest do
  use ExUnit.Case, async: false

  alias BotArmyPara.Journal.Worker
  alias BotArmyPara.NATS.Consumer

  # The reconcile loop reads the consumer's role and samples the queue, so it is
  # parked far in the future: these tests are about what the answer says.
  @no_reconcile [role: :standby, reconcile_ms: 600_000]

  test "with no worker running, health says unknown instead of crashing" do
    payload = Consumer.health_payload()
    assert payload["status"] == "unknown"
    assert payload["journal"]["signal"] == "unknown"
  end

  test "a standby answers ok and names itself standby" do
    start_supervised!({Worker, @no_reconcile})

    payload = Consumer.health_payload()

    assert payload["service"] == "para"
    assert payload["version"] == Mix.Project.config()[:version]
    assert payload["role"] == "standby"
    assert payload["status"] == "healthy"
  end

  test "a primary that cannot listen reports degraded, because its queue is not draining" do
    start_supervised!({Worker, role: :primary, reconcile_ms: 600_000})

    payload = Consumer.health_payload()

    assert payload["role"] == "primary"
    assert payload["status"] == "degraded"
    assert payload["journal"]["signal"] == "degraded"
    assert payload["journal"]["listening"] == false
  end

  test "the answer carries the numbers the queue is judged by" do
    start_supervised!({Worker, @no_reconcile})
    payload = Consumer.health_payload()

    assert Map.has_key?(payload["journal"], "pending")
    assert Map.has_key?(payload["journal"], "ack_pending")
    assert Map.has_key?(payload["journal"], "delivered")
    assert payload["at"] =~ "T"
  end
end
