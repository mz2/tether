defmodule TetherRelay.ProtectionsTest do
  use ExUnit.Case, async: true

  alias TetherRelay.{Protections, RateLimiter}

  describe "check_message_size/2" do
    test "allows messages within limit" do
      assert {:ok, 5} = Protections.check_message_size("hello", 10)
    end

    test "rejects messages over limit" do
      assert {:error, 5} = Protections.check_message_size("hello", 3)
    end

    test "allows messages at exact limit" do
      assert {:ok, 5} = Protections.check_message_size("hello", 5)
    end
  end

  describe "check_connection_cap/2" do
    test "allows connections below cap" do
      assert Protections.check_connection_cap(3, 8)
    end

    test "rejects connections at cap" do
      refute Protections.check_connection_cap(8, 8)
    end

    test "rejects connections over cap" do
      refute Protections.check_connection_cap(9, 8)
    end
  end

  describe "check_room_expired/3" do
    test "returns false when TTL is 0" do
      refute Protections.check_room_expired(0, 0)
    end

    test "returns false when room is within TTL" do
      now = System.system_time(:millisecond)
      refute Protections.check_room_expired(now - 1_000, 60_000, now)
    end

    test "returns true when room exceeds TTL" do
      now = System.system_time(:millisecond)
      assert Protections.check_room_expired(now - 120_000, 60_000, now)
    end
  end

  describe "RateLimiter" do
    test "allows messages within limit" do
      {:ok, limiter} = RateLimiter.start_link(window_ms: 1_000, max_messages: 3)
      assert RateLimiter.track(limiter, 1, 1000)
      assert RateLimiter.track(limiter, 1, 1001)
      assert RateLimiter.track(limiter, 1, 1002)
    end

    test "rejects messages over limit" do
      {:ok, limiter} = RateLimiter.start_link(window_ms: 1_000, max_messages: 2)
      assert RateLimiter.track(limiter, 1, 1000)
      assert RateLimiter.track(limiter, 1, 1001)
      refute RateLimiter.track(limiter, 1, 1002)
    end

    test "allows messages after window expires" do
      {:ok, limiter} = RateLimiter.start_link(window_ms: 100, max_messages: 2)
      assert RateLimiter.track(limiter, 1, 1000)
      assert RateLimiter.track(limiter, 1, 1050)
      refute RateLimiter.track(limiter, 1, 1060)
      # After window expires
      assert RateLimiter.track(limiter, 1, 1200)
    end

    test "tracks clients independently" do
      {:ok, limiter} = RateLimiter.start_link(window_ms: 1_000, max_messages: 1)
      assert RateLimiter.track(limiter, 1, 1000)
      assert RateLimiter.track(limiter, 2, 1000)
      refute RateLimiter.track(limiter, 1, 1001)
      refute RateLimiter.track(limiter, 2, 1001)
    end

    test "remove clears client state" do
      {:ok, limiter} = RateLimiter.start_link(window_ms: 1_000, max_messages: 1)
      assert RateLimiter.track(limiter, 1, 1000)
      refute RateLimiter.track(limiter, 1, 1001)
      RateLimiter.remove(limiter, 1)
      assert RateLimiter.track(limiter, 1, 1002)
    end
  end
end
