defmodule BotArmyPara.NATS.LocalSubjectsTest do
  use ExUnit.Case, async: true

  alias BotArmyPara.NATS.Consumer

  @held ~w(para.handheld.state para.handheld.switch)

  test "the node that owns the device answers the handheld switches" do
    subjects = Consumer.base_subjects_for("air", "air")

    for subject <- @held, do: assert(subject in subjects)
    assert "para.fs.write" in subjects
  end

  test "another node does not answer for a device it cannot reach" do
    subjects = Consumer.base_subjects_for("mini", "air")

    for subject <- @held, do: refute(subject in subjects)
    assert "para.fs.write" in subjects
    assert "bot.para.health" in subjects
  end

  test "moving the owner moves the door, so the rule is not a literal about air" do
    subjects = Consumer.base_subjects_for("mini", "mini")

    for subject <- @held, do: assert(subject in subjects)
    refute "para.handheld.state" in Consumer.base_subjects_for("air", "mini")
  end

  test "the default owner is air, which is where adb talks to the device" do
    assert Consumer.handheld_node() == "air"
  end
end
