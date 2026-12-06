defmodule Mongo.Telemetry do
  @moduledoc false

  @collection_commands [
    :aggregate,
    :collMod,
    :collStats,
    :count,
    :create,
    :createIndexes,
    :delete,
    :distinct,
    :drop,
    :dropIndexes,
    :find,
    :findAndModify,
    :insert,
    :killCursors,
    :listIndexes,
    :mapReduce,
    :update,
    :validate
  ]

  @attempt {__MODULE__, :attempt}
  @no_attempt %{database: nil, address: nil, error: nil, returned_documents: nil, reply_bytes: nil}

  @doc """
  Emits `[:mongodb_driver, :command, :start | :stop | :exception]` around one logical operation:
  every retry and the server selection of each. The stop carries the operation's error, the database
  and server of the last reply it decoded (see `succeeded/3` and `failed/3`), or the server whose
  connection failed, and two sizes of the reply the result came from: `reply_bytes`, its size on the
  wire, and `returned_documents`, how many documents a cursor batch or `findAndModify` returned.
  Both are `nil` when the result came from no reply, such as a connection failure after an earlier
  attempt's reply; `returned_documents` is also `nil` for every other command and for a failure.
  `fun`'s result is returned as is. `:caller` is the process the operation runs for: the session's
  caller for commit and abort, which run in the session process, and the emitting process otherwise.
  """
  @spec span(GenServer.server() | nil, BSON.document(), Keyword.t(), (-> result)) :: result when result: var
  def span(topology, cmd, opts, fun) do
    {command, collection} = parts(cmd)
    %{database: database, servers: servers} = topology(topology)

    metadata = %{
      command: command,
      collection: collection,
      cmd: cmd,
      database: opts[:database] || database,
      servers: servers,
      options: Keyword.get(opts, :telemetry_options, []),
      caller: Keyword.get(opts, :telemetry_caller, self())
    }

    outer = Process.delete(@attempt)

    try do
      :telemetry.span([:mongodb_driver, :command], metadata, fn ->
        result = fun.()
        {result, Map.merge(metadata, stop(Process.get(@attempt), result))}
      end)
    after
      if outer, do: Process.put(@attempt, outer), else: Process.delete(@attempt)
    end
  end

  # Each attempt's reply is recorded, in the process that got it, for the span around it.

  @doc false
  @spec succeeded(map, BSON.document(), non_neg_integer) :: :ok
  def succeeded(event, reply, bytes), do: record(event, reply_error(reply), returned_documents(reply), bytes)

  @doc false
  @spec failed(map, Exception.t(), non_neg_integer) :: :ok
  def failed(event, error, bytes), do: record(event, error, nil, bytes)

  defp record(event, error, returned_documents, reply_bytes) do
    Process.put(@attempt, %{
      database: Map.get(event, :database_name),
      address: Map.get(event, :address),
      error: error,
      returned_documents: returned_documents,
      reply_bytes: reply_bytes
    })

    :ok
  end

  defp returned_documents(%{"cursor" => %{"firstBatch" => batch}}), do: batch_length(batch)
  defp returned_documents(%{"cursor" => %{"nextBatch" => batch}}), do: batch_length(batch)
  defp returned_documents(%{"lastErrorObject" => _, "value" => nil}), do: 0
  defp returned_documents(%{"lastErrorObject" => _, "value" => _}), do: 1
  defp returned_documents(_reply), do: nil

  defp batch_length(%BSON.LazyDocuments{} = batch), do: BSON.LazyDocuments.count(batch)
  defp batch_length(batch) when is_list(batch), do: length(batch)

  @doc false
  @spec register_topology(String.t() | nil, [String.t()]) :: :ok
  def register_topology(database, servers) do
    _ = Registry.register(__MODULE__, self(), %{database: database, servers: servers})
    :ok
  rescue
    ArgumentError -> :ok
  end

  defp topology(nil), do: %{database: nil, servers: []}

  defp topology(topology) do
    with pid when is_pid(pid) <- GenServer.whereis(topology),
         [{^pid, info}] <- Registry.lookup(__MODULE__, pid) do
      info
    else
      _ -> %{database: nil, servers: []}
    end
  rescue
    _error -> %{database: nil, servers: []}
  end

  defp stop(attempt, result) do
    attempt = attempt || @no_attempt

    stopped =
      case result do
        {:error, %Mongo.Error{host: host} = error} when is_binary(host) -> %{attempt | address: host, error: error, returned_documents: nil, reply_bytes: nil}
        {:error, error} when error == attempt.error -> %{attempt | returned_documents: nil}
        {:error, error} -> %{attempt | error: error, returned_documents: nil, reply_bytes: nil}
        _result -> attempt
      end

    case stopped do
      %{database: database} when is_binary(database) -> stopped
      _none -> Map.delete(stopped, :database)
    end
  end

  defp parts([{command, value} | params]) do
    case command do
      :getMore -> {command, :proplists.get_value(:collection, params, nil)}
      :renameCollection when is_binary(value) -> {command, value |> String.split(".", parts: 2) |> List.last()}
      command when command in @collection_commands and is_binary(value) -> {command, value}
      command -> {command, nil}
    end
  end

  defp parts(_cmd), do: {nil, nil}

  defp reply_error(%{"writeErrors" => write_errors} = doc), do: %Mongo.WriteError{n: doc["n"], ok: doc["ok"], write_errors: write_errors}
  defp reply_error(%{"writeConcernError" => error}), do: Mongo.Error.exception(error)
  defp reply_error(_doc), do: nil
end
