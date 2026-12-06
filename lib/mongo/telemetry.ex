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

  @doc """
  Emits `[:mongodb_driver, :command, :start | :stop | :exception]` around one logical operation:
  every retry and the server selection of each. The stop carries the database and server of the
  last reply the operation got (see `attempt/2`), its error, and `returned_rows`: the documents a
  cursor batch or `findAndModify` returned, `nil` for every other command and for a failure. `fun`'s result is returned as is.
  `:caller` is the process the operation runs for: the session's caller for commit and abort,
  which run in the session process, and the emitting process otherwise.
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

  @doc false
  # Records one attempt's reply, in the process that got it, for the span around it.
  @spec attempt(map, Exception.t() | nil) :: :ok
  def attempt(event, error), do: record(event, error, nil)

  @doc false
  # Records a reply the server accepted, with how many documents it returned.
  @spec reply(map, BSON.document()) :: :ok
  def reply(event, reply), do: record(event, reply_error(reply), returned_rows(reply))

  defp record(event, error, returned_rows) do
    Process.put(@attempt, %{database: Map.get(event, :database_name), address: Map.get(event, :address), error: error, returned_rows: returned_rows})
    :ok
  end

  defp returned_rows(%{"cursor" => %{"firstBatch" => batch}}), do: batch_length(batch)
  defp returned_rows(%{"cursor" => %{"nextBatch" => batch}}), do: batch_length(batch)
  defp returned_rows(%{"lastErrorObject" => _, "value" => nil}), do: 0
  defp returned_rows(%{"lastErrorObject" => _, "value" => _}), do: 1
  defp returned_rows(_reply), do: nil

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
    attempt = attempt || %{database: nil, address: nil, error: nil, returned_rows: nil}

    {address, error, returned_rows} =
      case result do
        {:error, %Mongo.Error{host: host} = error} when is_binary(host) -> {host, error, nil}
        {:error, error} -> {attempt.address, error, nil}
        _result -> {attempt.address, attempt.error, attempt.returned_rows}
      end

    stop = %{address: address, error: error, returned_rows: returned_rows}

    case attempt.database do
      database when is_binary(database) -> Map.put(stop, :database, database)
      _none -> stop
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

  @spec reply_error(map) :: Mongo.WriteError.t() | Mongo.Error.t() | nil
  def reply_error(%{"writeErrors" => write_errors} = doc), do: %Mongo.WriteError{n: doc["n"], ok: doc["ok"], write_errors: write_errors}
  def reply_error(%{"writeConcernError" => error}), do: Mongo.Error.exception(error)
  def reply_error(_doc), do: nil
end
