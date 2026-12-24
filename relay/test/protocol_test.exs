defmodule TetherRelay.ProtocolTest do
  use ExUnit.Case, async: true

  alias TetherRelay.Protocol

  describe "parse_message/1" do
    test "parses %LOR binary prefix" do
      data = <<1, 2, 3, 4>>
      message = "%LOR" <> data
      assert {:loro, ^data} = Protocol.parse_message(message)
    end

    test "parses %EPH JSON prefix" do
      json = Jason.encode!(%{"type" => "presence", "data" => %{"avatarHue" => 180}})
      message = "%EPH" <> json
      assert {:ephemeral, %{"type" => "presence"}} = Protocol.parse_message(message)
    end

    test "returns :unknown for unrecognized messages" do
      assert {:unknown, "hello"} = Protocol.parse_message("hello")
    end

    test "returns :unknown for malformed %EPH JSON" do
      message = "%EPH{not valid json"
      assert {:unknown, _} = Protocol.parse_message(message)
    end
  end

  describe "create_loro_message/1" do
    test "prepends %LOR prefix" do
      data = <<5, 6, 7>>
      result = Protocol.create_loro_message(data)
      assert result == <<"%LOR", 5, 6, 7>>
    end
  end

  describe "create_ephemeral_message/1" do
    test "prepends %EPH and JSON-encodes" do
      data = %{"type" => "joined", "actor_id" => 1}
      result = Protocol.create_ephemeral_message(data)
      assert String.starts_with?(result, "%EPH")
      assert {:ok, decoded} = Jason.decode(String.replace_prefix(result, "%EPH", ""))
      assert decoded["type"] == "joined"
      assert decoded["actor_id"] == 1
    end
  end
end
