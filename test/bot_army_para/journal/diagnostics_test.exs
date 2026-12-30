defmodule BotArmyPara.Journal.DiagnosticsTest do
  use ExUnit.Case, async: true

  alias BotArmyPara.Journal.{Diagnostics, Worker}

  describe "signal/1 (what the fleet sees)" do
    test "a draining queue on the primary is nominal" do
      assert Worker.signal(%{
               role: :primary,
               listening: true,
               stats: %{pending: 0, ack_pending: 0}
             }) == :nominal
    end

    test "any pending entry is degraded — someone's write is sitting there" do
      assert Worker.signal(%{
               role: :primary,
               listening: true,
               stats: %{pending: 1, ack_pending: 0}
             }) == :degraded
    end

    test "a big backlog is critical" do
      assert Worker.signal(%{
               role: :primary,
               listening: true,
               stats: %{pending: 101, ack_pending: 0}
             }) == :critical
    end

    test "a primary that is not listening is degraded, not silent" do
      assert Worker.signal(%{role: :primary, listening: false, stats: nil}) == :degraded
    end

    test "a standby holding its place is nominal" do
      assert Worker.signal(%{role: :standby, listening: false, stats: nil}) == :nominal
    end

    test "no sample yet is degraded, never a fake zero" do
      assert Worker.signal(%{role: :primary, listening: true, stats: nil}) == :degraded
    end
  end

  test "a parked entry keeps the body, so it can be applied by hand" do
    body =
      Jason.encode!(%{"subject" => "para.capture.append", "reason" => "append", "body" => "{:ok}"})

    message = %{"seq" => 42, "data" => Base.encode64(body)}

    entry = Diagnostics.normalize_entry(message)

    assert entry.seq == 42
    assert entry.subject == "para.capture.append"
    assert entry.reason == "append"
    assert entry.body == "{:ok}"
  end

  test "an unreadable parked body degrades to an empty map, not a crash" do
    entry = Diagnostics.normalize_entry(%{"seq" => 7, "data" => "not-base64!"})
    assert entry.seq == 7
    assert entry.reason == nil
  end

  test "the parked limit is clamped to something a human can read" do
    assert Diagnostics.clamp_limit(nil) == 5
    assert Diagnostics.clamp_limit(0) == 1
    assert Diagnostics.clamp_limit("12") == 12
    assert Diagnostics.clamp_limit(10_000) == 50
  end

  describe "parked/3" do
    test "walks the stream newest-first and stops at the limit" do
      messages = %{
        1 => %{"subject" => "para.capture.append", "body" => "one"},
        2 => %{"subject" => "para.capture.append", "body" => "two"},
        3 => %{"subject" => "para.capture.append", "body" => "three"}
      }

      requester = fn _conn, _subject, payload, _opts ->
        seq = payload |> Jason.decode!() |> Map.fetch!("seq")

        case Map.fetch(messages, seq) do
          {:ok, body} ->
            {:ok,
             %{
               body:
                 Jason.encode!(%{
                   "message" => %{"seq" => seq, "data" => Base.encode64(Jason.encode!(body))}
                 })
             }}

          :error ->
            {:ok, %{body: Jason.encode!(%{"error" => %{"code" => 10_037}})}}
        end
      end

      assert {:ok, entries} = Diagnostics.parked(:conn, 2, requester: requester)
      assert Enum.map(entries, & &1.body) == ["three", "two"]
    end

    test "a timeout is an error, not an empty list" do
      requester = fn _conn, _subject, _payload, _opts -> {:error, :timeout} end
      assert Diagnostics.parked(:conn, 5, requester: requester) == {:error, :timeout}
    end
  end

  describe "stats/2" do
    test "reports depth, and unknown stays unknown" do
      requester = fn _conn, _subject, _payload, _opts ->
        {:ok,
         %{
           body:
             Jason.encode!(%{
               "num_pending" => 3,
               "num_ack_pending" => 1,
               "ack_floor" => %{"stream_seq" => 10},
               "delivered" => %{"stream_seq" => 14}
             })
         }}
      end

      assert {:ok, stats} = Diagnostics.stats(:conn, requester: requester)
      assert stats.pending == 3
      assert stats.ack_pending == 1
      assert stats.ack_floor == 10
      assert stats.delivered == 14
    end

    test "a server error is returned, never zeros" do
      requester = fn _conn, _subject, _payload, _opts ->
        {:ok,
         %{
           body:
             Jason.encode!(%{"error" => %{"code" => 404, "description" => "consumer not found"}})
         }}
      end

      assert {:error, %{"code" => 404}} = Diagnostics.stats(:conn, requester: requester)
    end
  end
end
