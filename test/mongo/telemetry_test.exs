defmodule Mongo.TelemetryTest do
  use CollectionCase

  def forward(_event, _measurements, metadata, parent), do: send(parent, {:executed, metadata})

  setup %{test: test} do
    :telemetry.attach("#{inspect(test)}", [:mongodb_driver, :execution], &__MODULE__.forward/4, self())
    on_exit(fn -> :telemetry.detach("#{inspect(test)}") end)
    [coll: "telemetry_#{:erlang.phash2(test)}"]
  end

  test "only the client pool carries the topology's label, not the monitors' connections" do
    test = self()
    id = make_ref()

    :telemetry.attach(id, [:db_connection, :checkout], fn _, _, metadata, _ -> send(test, {:checkout, metadata}) end, nil)
    on_exit(fn -> :telemetry.detach(id) end)

    {:ok, top} = Mongo.start_link(database: "mongodb_test", seeds: ["127.0.0.1:27017"], label: :labeled_topology)
    {:ok, _} = Mongo.command(top, ping: 1)
    Process.sleep(200)

    {labeled, unlabeled} =
      Stream.repeatedly(fn ->
        receive do
          {:checkout, metadata} -> metadata
        after
          0 -> nil
        end
      end)
      |> Enum.take_while(& &1)
      |> Enum.split_with(&(&1.label == :labeled_topology))

    assert [_ | _] = labeled
    assert [_ | _] = unlabeled
    assert [_client_pool] = labeled |> Enum.map(& &1.pool) |> Enum.uniq()
  end

  test "a write that failed stops with its write errors", %{pid: top, coll: coll} do
    attach_commands(self())
    {:error, error} = Mongo.update_one(top, coll, %{}, %{"$bad" => %{name: "b"}})
    assert_receive {:command, :stop, _, %{command: :update, collection: ^coll, error: %Mongo.WriteError{write_errors: [%{"code" => 9}]}}}
    assert [%{"code" => 9}] = error.write_errors
  end

  def forward_command(event, measurements, metadata, parent), do: send(parent, {:command, List.last(event), measurements, metadata})

  defp attach_commands(test) do
    id = make_ref()
    events = [[:mongodb_driver, :command, :start], [:mongodb_driver, :command, :stop], [:mongodb_driver, :command, :exception]]
    :telemetry.attach_many(id, events, &__MODULE__.forward_command/4, test)
    on_exit(fn -> :telemetry.detach(id) end)
  end

  def forward_command_with_pid(event, measurements, metadata, parent), do: send(parent, {:command, List.last(event), measurements, metadata, self()})

  test "a command emits start and stop in the calling process, with its database and configured servers", %{pid: top, coll: coll} do
    attach_commands(self())
    {:ok, _} = Mongo.insert_one(top, coll, %{name: "a"})

    assert_receive {:command, :start, %{system_time: _}, %{command: :insert, collection: ^coll, cmd: [{:insert, ^coll} | _], database: "mongodb_test", servers: ["127.0.0.1:27017"], caller: caller, telemetry_span_context: ref}}
    assert caller == self()
    assert_receive {:command, :stop, %{duration: duration}, %{command: :insert, collection: ^coll, database: "mongodb_test", address: address, error: nil, telemetry_span_context: ^ref}}
    assert address =~ ":27017"
    assert duration > 0
  end

  test "a retried write is one command span, stopped with the attempt that succeeded", %{pid: top, coll: coll} do
    attach_commands(self())

    {:ok, _} = Mongo.admin_command(top, configureFailPoint: "failCommand", mode: [times: 1], data: [failCommands: ["insert"], errorCode: 91, errorLabels: ["RetryableWriteError"]])
    {:ok, _} = Mongo.insert_one(top, coll, %{name: "a"})

    assert_receive {:command, :start, _, %{command: :insert, telemetry_span_context: ref}}
    assert_receive {:command, :stop, _, %{command: :insert, error: nil, telemetry_span_context: ^ref}}
    refute_receive {:command, :start, _, %{command: :insert}}
  end

  test "a command that finds no server stops with the selection error" do
    attach_commands(self())
    {:ok, top} = Mongo.start_link(database: "mongodb_test", seeds: ["127.0.0.1:1"], checkout_timeout: 200)

    catch_exit(Mongo.find_one(top, "c", %{}, checkout_timeout: 200))

    assert_receive {:command, :start, _, %{command: :find, database: "mongodb_test", servers: ["127.0.0.1:1"]}}
    assert_receive {:command, :exception, _, %{command: :find, kind: :exit}}
  end

  test "a command names a collection only when it acts on one", %{pid: top, coll: coll} do
    attach_commands(self())
    {:ok, _} = Mongo.insert_one(top, coll, %{name: "a"})
    {:ok, _} = Mongo.admin_command(top, renameCollection: "mongodb_test.#{coll}", to: "mongodb_test.#{coll}_renamed")
    {:ok, _} = Mongo.admin_command(top, getParameter: "*")
    renamed = "#{coll}_renamed"

    assert_receive {:command, :start, _, %{command: :renameCollection, collection: ^coll}}
    assert_receive {:command, :start, _, %{command: :getParameter, collection: nil}}
    {:ok, _} = Mongo.command(top, drop: renamed)
  end

  test "a command that fails on the server stops with its error", %{pid: top, coll: coll} do
    attach_commands(self())
    {:error, error} = Mongo.find_one(top, coll, %{"$bad" => 1})
    assert_receive {:command, :stop, _, %{command: :find, error: ^error, returned_documents: nil, reply_bytes: bytes}}
    assert bytes > 0
  end

  test "a command whose connection times out stops with the network error", %{pid: top, coll: coll} do
    {:ok, _} = Mongo.insert_one(top, coll, %{name: "a"})
    attach_commands(self())

    {:error, %Mongo.Error{message: message} = error} = Mongo.find_one(top, coll, %{"$where" => "sleep(500) || true"}, timeout: 100)

    assert message =~ "tcp recv"
    assert_receive {:command, :stop, _, %{command: :find, collection: ^coll, address: address, error: ^error, reply_bytes: nil}}
    assert address =~ ":27017"
  end

  test "an operation whose last attempt failed without a reply stops without an earlier attempt's reply size" do
    attach_commands(self())
    event = %{database_name: "earlier_db", address: "earlier:27017"}
    error = %Mongo.Error{message: "tcp recv: closed", host: "later:27017"}

    {:error, ^error} =
      Mongo.Telemetry.span(nil, [find: "coll"], [], fn ->
        :ok = Mongo.Telemetry.failed(event, %Mongo.Error{message: "not primary", code: 10_107}, 120)
        {:error, error}
      end)

    assert_receive {:command, :stop, _, %{database: "earlier_db", address: "later:27017", error: ^error, reply_bytes: nil, returned_documents: nil}}

    no_server = %Mongo.Error{message: "no server"}

    {:error, ^no_server} =
      Mongo.Telemetry.span(nil, [find: "coll"], [], fn ->
        :ok = Mongo.Telemetry.failed(event, %Mongo.Error{message: "not primary", code: 10_107}, 120)
        {:error, no_server}
      end)

    assert_receive {:command, :stop, _, %{database: "earlier_db", address: "earlier:27017", error: ^no_server, reply_bytes: nil}}
  end

  test "a lazily decoded getMore stops when its reply arrives, before its batch is consumed", %{pid: top, coll: coll, catcher: catcher} do
    ref = Process.monitor(catcher)
    EventCatcher.stop(catcher)
    assert_receive {:DOWN, ^ref, _, _, _}
    assert [] == Registry.lookup(:events_registry, :commands)

    {:ok, _} = Mongo.insert_many(top, coll, Enum.map(1..300, &%{n: &1}))
    attach_commands(self())

    top
    |> Mongo.find(coll, %{}, batch_size: 150)
    |> Stream.take(151)
    |> Stream.run()

    assert_received {:command, :stop, _, %{command: :getMore, collection: ^coll, database: "mongodb_test"}}
  end

  test "a write concern error fails the command", %{pid: top, coll: coll} do
    attach_commands(self())
    {:ok, _} = Mongo.insert_one(top, coll, %{name: "a"}, w: 2, wtimeout: 1)
    assert_receive {:command, :stop, _, %{command: :insert, error: %Mongo.Error{}}}
  end

  test "a transaction's commit is a command span from the session process, for its caller", %{pid: top, coll: coll} do
    id = make_ref()
    :telemetry.attach_many(id, [[:mongodb_driver, :command, :start], [:mongodb_driver, :command, :stop]], &__MODULE__.forward_command_with_pid/4, self())
    on_exit(fn -> :telemetry.detach(id) end)
    test = self()

    :ok =
      Mongo.transaction(top, fn ->
        {:ok, _} = Mongo.insert_one(top, coll, %{name: "a"})
        :ok
      end)

    assert_receive {:command, :start, _, %{command: :commitTransaction, database: "admin", servers: [_ | _], caller: ^test}, session}
    assert session != test
    assert_receive {:command, :stop, _, %{command: :commitTransaction, error: nil}, ^session}
  end

  test "a transaction's abort is a command span from the session process, for its caller", %{pid: top, coll: coll} do
    id = make_ref()
    :telemetry.attach_many(id, [[:mongodb_driver, :command, :start]], &__MODULE__.forward_command_with_pid/4, self())
    on_exit(fn -> :telemetry.detach(id) end)
    test = self()

    :error =
      Mongo.transaction(top, fn ->
        {:ok, _} = Mongo.insert_one(top, coll, %{name: "a"})
        :error
      end)

    assert_receive {:command, :start, _, %{command: :abortTransaction, caller: ^test}, session}
    assert session != test
  end

  test "a reply stops with how many documents it returned, a lazy getMore batch included", %{pid: top, coll: coll} do
    {:ok, _} = Mongo.insert_many(top, coll, Enum.map(1..300, &%{n: &1}))
    attach_commands(self())

    top |> Mongo.find(coll, %{}, batch_size: 120) |> Stream.run()
    assert_received {:command, :stop, _, %{command: :find, returned_documents: 120}}
    assert_received {:command, :stop, _, %{command: :getMore, returned_documents: 120}}
    assert_received {:command, :stop, _, %{command: :getMore, returned_documents: 60}}

    {:ok, _} = Mongo.find_one_and_update(top, coll, %{n: 1}, %{"$set" => %{m: 1}})
    assert_received {:command, :stop, _, %{command: :findAndModify, returned_documents: 1}}

    {:ok, %Mongo.FindAndModifyResult{value: nil}} = Mongo.find_one_and_update(top, coll, %{n: 0}, %{"$set" => %{m: 1}})
    assert_received {:command, :stop, _, %{command: :findAndModify, returned_documents: 0}}

    {:ok, _} = Mongo.insert_one(top, coll, %{n: 301})
    assert_received {:command, :stop, _, %{command: :insert, returned_documents: nil}}
  end

  test "a reply stops with its size on the wire, a reply carrying an error included", %{pid: top, coll: coll} do
    {:ok, _} = Mongo.insert_many(top, coll, Enum.map(1..100, &%{n: &1, text: String.duplicate("a", 1_000)}))
    attach_commands(self())

    [_ | _] = top |> Mongo.find(coll, %{}, batch_size: 60) |> Enum.to_list()
    assert_received {:command, :stop, _, %{command: :find, reply_bytes: find_bytes}}
    assert_received {:command, :stop, _, %{command: :getMore, reply_bytes: get_more_bytes}}
    assert find_bytes > 60 * 1_000 and find_bytes < 61 * 1_100
    assert get_more_bytes > 40 * 1_000 and get_more_bytes < 41 * 1_100

    {:ok, _} = Mongo.insert_one(top, coll, %{_id: 1})
    assert_receive {:command, :stop, _, %{command: :insert, error: nil, reply_bytes: insert_bytes}}
    assert insert_bytes > 0

    {:error, _} = Mongo.insert_one(top, coll, %{_id: 1})
    assert_receive {:command, :stop, _, %{command: :insert, error: %Mongo.WriteError{}, reply_bytes: error_bytes}}
    assert error_bytes > insert_bytes
  end
end
