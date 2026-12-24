defmodule LoroTest do
  use ExUnit.Case, async: true

  describe "document lifecycle" do
    test "new/0 creates a document" do
      doc = Loro.new()
      assert is_reference(doc)
    end

    test "export_snapshot/1 returns binary" do
      doc = Loro.new()
      snapshot = Loro.export_snapshot(doc)
      assert is_binary(snapshot)
      assert byte_size(snapshot) > 0
    end

    test "export_updates/1 returns binary" do
      doc = Loro.new()
      updates = Loro.export_updates(doc)
      assert is_binary(updates)
    end

    test "import/2 accepts a snapshot" do
      doc1 = Loro.new()
      :ok = Loro.text_insert(doc1, "content", 0, "hello")
      snapshot = Loro.export_snapshot(doc1)

      doc2 = Loro.new()
      assert :ok = Loro.import(doc2, snapshot)
      assert Loro.text_value(doc2, "content") == "hello"
    end

    test "import/2 accepts updates" do
      doc1 = Loro.new()
      :ok = Loro.text_insert(doc1, "content", 0, "hello")
      updates = Loro.export_updates(doc1)

      doc2 = Loro.new()
      assert :ok = Loro.import(doc2, updates)
      assert Loro.text_value(doc2, "content") == "hello"
    end
  end

  describe "text container" do
    test "insert and read" do
      doc = Loro.new()
      :ok = Loro.text_insert(doc, "title", 0, "Hello")
      assert Loro.text_value(doc, "title") == "Hello"
    end

    test "multiple inserts" do
      doc = Loro.new()
      :ok = Loro.text_insert(doc, "body", 0, "Hello")
      :ok = Loro.text_insert(doc, "body", 5, ", world!")
      assert Loro.text_value(doc, "body") == "Hello, world!"
    end

    test "delete" do
      doc = Loro.new()
      :ok = Loro.text_insert(doc, "body", 0, "Hello, world!")
      :ok = Loro.text_delete(doc, "body", 5, 8)
      assert Loro.text_value(doc, "body") == "Hello"
    end

    test "empty text container returns empty string" do
      doc = Loro.new()
      assert Loro.text_value(doc, "nonexistent") == ""
    end
  end

  describe "map container" do
    test "insert and get string" do
      doc = Loro.new()
      :ok = Loro.map_insert(doc, "settings", "name", "Alice")
      assert Loro.map_get(doc, "settings", "name") == "Alice"
    end

    test "insert and get integer" do
      doc = Loro.new()
      :ok = Loro.map_insert(doc, "settings", "count", 42)
      assert Loro.map_get(doc, "settings", "count") == 42
    end

    test "insert and get float" do
      doc = Loro.new()
      :ok = Loro.map_insert(doc, "settings", "volume", 0.8)
      assert Loro.map_get(doc, "settings", "volume") == 0.8
    end

    test "insert and get boolean" do
      doc = Loro.new()
      :ok = Loro.map_insert(doc, "settings", "enabled", true)
      assert Loro.map_get(doc, "settings", "enabled") == true
    end

    test "insert and get null" do
      doc = Loro.new()
      :ok = Loro.map_insert(doc, "settings", "empty", nil)
      assert Loro.map_get(doc, "settings", "empty") == nil
    end

    test "get missing key returns nil" do
      doc = Loro.new()
      assert Loro.map_get(doc, "settings", "missing") == nil
    end

    test "delete removes key" do
      doc = Loro.new()
      :ok = Loro.map_insert(doc, "settings", "name", "Alice")
      :ok = Loro.map_delete(doc, "settings", "name")
      assert Loro.map_get(doc, "settings", "name") == nil
    end

    test "overwrite existing key" do
      doc = Loro.new()
      :ok = Loro.map_insert(doc, "settings", "name", "Alice")
      :ok = Loro.map_insert(doc, "settings", "name", "Bob")
      assert Loro.map_get(doc, "settings", "name") == "Bob"
    end
  end

  describe "sync between documents" do
    test "snapshot sync preserves text" do
      doc_a = Loro.new()
      :ok = Loro.text_insert(doc_a, "notes", 0, "Hello from A")

      snapshot = Loro.export_snapshot(doc_a)
      doc_b = Loro.new()
      :ok = Loro.import(doc_b, snapshot)

      assert Loro.text_value(doc_b, "notes") == "Hello from A"
    end

    test "update sync preserves text" do
      doc_a = Loro.new()
      :ok = Loro.text_insert(doc_a, "notes", 0, "Hello from A")

      updates = Loro.export_updates(doc_a)
      doc_b = Loro.new()
      :ok = Loro.import(doc_b, updates)

      assert Loro.text_value(doc_b, "notes") == "Hello from A"
    end

    test "snapshot sync preserves map" do
      doc_a = Loro.new()
      :ok = Loro.map_insert(doc_a, "config", "key", "value")

      snapshot = Loro.export_snapshot(doc_a)
      doc_b = Loro.new()
      :ok = Loro.import(doc_b, snapshot)

      assert Loro.map_get(doc_b, "config", "key") == "value"
    end

    test "bidirectional merge converges" do
      doc_a = Loro.new()
      doc_b = Loro.new()

      :ok = Loro.map_insert(doc_a, "state", "from_a", "hello")
      :ok = Loro.map_insert(doc_b, "state", "from_b", "world")

      updates_a = Loro.export_updates(doc_a)
      updates_b = Loro.export_updates(doc_b)

      :ok = Loro.import(doc_a, updates_b)
      :ok = Loro.import(doc_b, updates_a)

      assert Loro.map_get(doc_a, "state", "from_a") == "hello"
      assert Loro.map_get(doc_a, "state", "from_b") == "world"
      assert Loro.map_get(doc_b, "state", "from_a") == "hello"
      assert Loro.map_get(doc_b, "state", "from_b") == "world"
    end
  end
end
