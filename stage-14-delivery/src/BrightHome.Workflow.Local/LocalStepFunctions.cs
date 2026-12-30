using System.Text.Json;
using System.Text.Json.Nodes;
using BrightHome.Orders;

namespace BrightHome.Workflow.Local;

/// <summary>An error with a name the state machine can match, such as Lambda.TooManyRequestsException.</summary>
public sealed class NamedErrorException(string errorName, string message) : Exception(message)
{
    public string ErrorName { get; } = errorName;
}

/// <summary>One execution of the state machine, as the local runner sees it.</summary>
public sealed class LocalExecution(string name, string input, DateTimeOffset startedAt)
{
    public string Name { get; } = name;
    public string Input { get; } = input;
    public DateTimeOffset StartedAt { get; } = startedAt;
    public DateTimeOffset? StoppedAt { get; internal set; }
    /// <summary>RUNNING, SUCCEEDED or FAILED.</summary>
    public string Status { get; internal set; } = "RUNNING";
    public string? Error { get; internal set; }
    /// <summary>Every state entered, in order, with retries and errors: the execution history.</summary>
    public List<string> History { get; } = [];
    public string? FinalState { get; internal set; }
    internal JsonNode? Data { get; set; }
    internal string? WaitingState { get; set; }
    internal string? WaitingToken { get; set; }
    /// <summary>The state the execution failed in, so it can be redriven from there.</summary>
    internal string? FailedState { get; set; }
    internal JsonNode? FailedStateInput { get; set; }
}

/// <summary>
/// A LOCAL STAND-IN for AWS Step Functions (Standard workflows), for scenarios and tests.
/// It runs the real definition in workflow/order-process.asl.json, calling C# delegates in
/// place of Lambda functions. It imitates the behavior the book relies on:
///  - StartExecution: the same name and input while running returns the running execution;
///    a name that belongs to a closed execution, or different input, is ExecutionAlreadyExists;
///    names are free again 90 days after an execution closes;
///  - Retry and Catch rules, matched by error name (an exception's type name, as Lambda reports it);
///  - ".waitForTaskToken" tasks pause until SendTaskSuccess or a timeout;
///  - SendTaskSuccess for a task that has closed is refused (TaskTimedOut);
///  - redrive restarts a failed execution from the state that failed.
/// It understands only the parts of the States Language this definition uses, and it
/// does not wait: retry intervals and Wait states are recorded, not slept.
/// </summary>
public sealed class LocalStepFunctions : IWorkflowStarter, ITaskCallbacks
{
    private readonly JsonObject _definition;
    private readonly Dictionary<string, Func<JsonNode, CancellationToken, Task<JsonNode?>>> _functions = [];
    private readonly Dictionary<string, LocalExecution> _executions = [];
    private readonly Dictionary<string, LocalExecution> _waiting = [];
    private readonly Dictionary<string, string> _earlyResults = [];
    private readonly TimeProvider _clock;
    private int _tokens;

    public static readonly TimeSpan NameReservation = TimeSpan.FromDays(90);
    public static readonly TimeSpan RedriveWindow = TimeSpan.FromDays(14);

    public LocalStepFunctions(string definitionJson, TimeProvider clock)
    {
        _definition = JsonNode.Parse(definitionJson)!.AsObject();
        _clock = clock;
    }

    /// <summary>Registers the C# delegate that stands in for the Lambda function named in ${NameArn}.</summary>
    public void Function<TIn, TOut>(string name, Func<TIn, CancellationToken, Task<TOut>> body)
    {
        var options = new JsonSerializerOptions(JsonSerializerDefaults.Web);
        _functions[name] = async (payload, ct) =>
        {
            var input = payload.Deserialize<TIn>(options)!;
            var output = await body(input, ct);
            return JsonSerializer.SerializeToNode(output, options);
        };
    }

    /// <summary>Teaching hook: called before each state is entered. Throw to imitate a fault.</summary>
    public Action<string, LocalExecution>? BeforeState { get; set; }

    public IReadOnlyCollection<LocalExecution> Executions => _executions.Values;

    public LocalExecution Get(string name) => _executions[name];

    // ---------------------------------------------------------------- IWorkflowStarter

    public async Task<StartResult> StartAsync(string executionName, string inputJson, CancellationToken ct)
    {
        if (_executions.TryGetValue(executionName, out var existing))
        {
            var released = existing.StoppedAt is { } stopped && _clock.GetUtcNow() - stopped >= NameReservation;
            if (!released)
            {
                if (existing.Status == "RUNNING" && JsonNode.DeepEquals(JsonNode.Parse(existing.Input), JsonNode.Parse(inputJson)))
                    return StartResult.AlreadyRunning;
                return StartResult.NameInUse;
            }
        }
        var execution = new LocalExecution(executionName, inputJson, _clock.GetUtcNow()) { Data = JsonNode.Parse(inputJson) };
        _executions[executionName] = execution;
        await RunAsync(execution, (string)_definition["StartAt"]!, ct);
        return StartResult.Started;
    }

    public Task<string?> GetStatusAsync(string executionName, CancellationToken ct) =>
        Task.FromResult(_executions.TryGetValue(executionName, out var e) ? e.Status : null);

    // ---------------------------------------------------------------- ITaskCallbacks

    public async Task<CallbackResult> SendSuccessAsync(string taskToken, string outputJson, CancellationToken ct)
    {
        if (!_waiting.Remove(taskToken, out var execution))
        {
            // A token handed out but not yet waited on: the task is still being started.
            if (_issued.Contains(taskToken) && !_closed.Contains(taskToken))
            {
                _earlyResults[taskToken] = outputJson;
                return CallbackResult.Delivered;
            }
            return CallbackResult.TaskClosed;
        }
        _closed.Add(taskToken);
        await ResumeAsync(execution, JsonNode.Parse(outputJson), ct);
        if (LoseNextCallbackReply)
        {
            // Failure injection: Step Functions applied the result, but the caller never hears so.
            LoseNextCallbackReply = false;
            throw new TimeoutException("simulated: SendTaskSuccess was applied, but its reply was lost");
        }
        return CallbackResult.Delivered;
    }

    /// <summary>Set to make the next accepted SendTaskSuccess lose its reply (an uncertain outcome).</summary>
    public bool LoseNextCallbackReply { get; set; }

    private readonly HashSet<string> _issued = [];
    private readonly HashSet<string> _closed = [];

    /// <summary>Imitates the task's TimeoutSeconds running out: the States.Timeout error is raised in the waiting state.</summary>
    public async Task TimeOutAsync(string executionName, CancellationToken ct = default)
    {
        var execution = _executions[executionName];
        var token = execution.WaitingToken ?? throw new InvalidOperationException("the execution is not waiting");
        _waiting.Remove(token);
        _closed.Add(token);
        var state = execution.WaitingState!;
        execution.WaitingState = null; execution.WaitingToken = null;
        execution.History.Add($"{state}: States.Timeout");
        var next = Catch(execution, StateDef(state), "States.Timeout", "the task timed out");
        if (next is null) Fail(execution, state, "States.Timeout");
        else await RunAsync(execution, next, ct);
    }

    /// <summary>
    /// Redrive: restart a failed execution from the state that failed, with the input that
    /// state received. States that succeeded are not run again. Allowed within 14 days.
    /// </summary>
    public async Task RedriveAsync(string executionName, CancellationToken ct = default)
    {
        var execution = _executions[executionName];
        if (execution.Status != "FAILED") throw new InvalidOperationException("only a failed execution can be redriven here");
        if (_clock.GetUtcNow() - execution.StoppedAt!.Value > RedriveWindow) throw new InvalidOperationException("the 14-day redrive window has passed");
        execution.Status = "RUNNING"; execution.StoppedAt = null; execution.Error = null;
        execution.History.Add("(redrive)");
        execution.Data = execution.FailedStateInput!.DeepClone();
        await RunAsync(execution, execution.FailedState!, ct);
    }

    // ---------------------------------------------------------------- running states

    private JsonObject StateDef(string name) => _definition["States"]![name]!.AsObject();

    private async Task RunAsync(LocalExecution execution, string stateName, CancellationToken ct)
    {
        string? current = stateName;
        while (current is not null)
        {
            var def = StateDef(current);
            var input = execution.Data!;
            try
            {
                BeforeState?.Invoke(current, execution);
            }
            catch (Exception ex)
            {
                execution.History.Add($"{current}: {ex.Message}");
                Fail(execution, current, "States.Runtime", input);
                return;
            }
            execution.History.Add(current);
            switch ((string)def["Type"]!)
            {
                case "Task":
                    var outcome = await TaskAsync(execution, current, def, input, ct);
                    if (outcome.Paused) return;
                    current = outcome.Next;
                    break;
                case "Choice":
                    current = Choose(def, input);
                    break;
                case "Pass":
                    var passOutput = def["Parameters"] is JsonObject p ? Resolve(p, input, execution, null) : input;
                    execution.Data = passOutput;
                    current = (string?)def["Next"];
                    break;
                case "Succeed":
                    Stop(execution, "SUCCEEDED", current);
                    return;
                case "Fail":
                    Fail(execution, current, (string?)def["Error"] ?? "States.Fail", null);
                    return;
                default:
                    throw new NotSupportedException($"state type {def["Type"]} is not supported by the local runner");
            }
        }
    }

    private readonly record struct TaskOutcome(bool Paused, string? Next);

    private async Task<TaskOutcome> TaskAsync(LocalExecution execution, string name, JsonObject def, JsonNode input, CancellationToken ct)
    {
        var resource = (string)def["Resource"]!;
        var waitsForToken = resource.EndsWith(".waitForTaskToken", StringComparison.Ordinal);
        var parameters = def["Parameters"]!.AsObject();
        var functionName = ((string)parameters["FunctionName"]!).Trim('$', '{', '}').Replace("Arn", "", StringComparison.Ordinal);
        var attempts = new Dictionary<int, int>();

        while (true)
        {
            string? token = null;
            if (waitsForToken)
            {
                token = $"token-{execution.Name}-{++_tokens}";
                _issued.Add(token);
            }
            var payload = Resolve(parameters["Payload"]!.AsObject(), input, execution, token);
            try
            {
                var result = await _functions[functionName](payload, ct);
                if (!waitsForToken)
                {
                    execution.Data = ApplyResultPath(def, input, new JsonObject { ["Payload"] = result });
                    return new TaskOutcome(false, (string?)def["Next"]);
                }
                // The function has run; the task now waits for SendTaskSuccess, unless it already came.
                if (_earlyResults.Remove(token!, out var early))
                {
                    _closed.Add(token!);
                    execution.Data = ApplyResultPath(def, input, JsonNode.Parse(early));
                    return new TaskOutcome(false, (string?)def["Next"]);
                }
                execution.WaitingState = name; execution.WaitingToken = token;
                _waiting[token!] = execution;
                execution.History.Add($"{name}: waiting for task token");
                return new TaskOutcome(true, null);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                if (token is not null) _closed.Add(token);
                var error = ex is NamedErrorException n ? n.ErrorName : ex.GetType().Name;
                execution.History.Add($"{name}: {error}");
                var retry = MatchRetry(def, error, attempts);
                if (retry is not null) { execution.History.Add($"{name}: retry after {retry}s"); continue; }
                var next = Catch(execution, def, error, ex.Message);
                if (next is not null) return new TaskOutcome(false, next);
                Fail(execution, name, error, input);
                return new TaskOutcome(false, null);
            }
        }
    }

    private async Task ResumeAsync(LocalExecution execution, JsonNode? output, CancellationToken ct)
    {
        var state = execution.WaitingState!;
        execution.WaitingState = null; execution.WaitingToken = null;
        var def = StateDef(state);
        execution.Data = ApplyResultPath(def, execution.Data!, output);
        var next = (string?)def["Next"];
        if (next is null) Stop(execution, "SUCCEEDED", state);
        else await RunAsync(execution, next, ct);
    }

    private static double? MatchRetry(JsonObject def, string error, Dictionary<int, int> attempts)
    {
        if (def["Retry"] is not JsonArray retriers) return null;
        for (int i = 0; i < retriers.Count; i++)
        {
            var r = retriers[i]!.AsObject();
            var names = r["ErrorEquals"]!.AsArray().Select(x => (string)x!).ToList();
            if (!names.Contains(error) && !names.Contains("States.ALL")) continue;
            var max = (int?)r["MaxAttempts"] ?? 3;
            var used = attempts.GetValueOrDefault(i);
            if (used >= max) return null;
            attempts[i] = used + 1;
            var interval = (double?)r["IntervalSeconds"] ?? 1;
            var backoff = (double?)r["BackoffRate"] ?? 2;
            return interval * Math.Pow(backoff, used);
        }
        return null;
    }

    private static string? Catch(LocalExecution execution, JsonObject def, string error, string cause)
    {
        if (def["Catch"] is not JsonArray catchers) return null;
        foreach (var c in catchers.Select(x => x!.AsObject()))
        {
            var names = c["ErrorEquals"]!.AsArray().Select(x => (string)x!).ToList();
            if (!names.Contains(error) && !names.Contains("States.ALL")) continue;
            var errorInfo = new JsonObject { ["Error"] = error, ["Cause"] = cause };
            execution.Data = ApplyResultPath(c, execution.Data!, errorInfo);
            return (string)c["Next"]!;
        }
        return null;
    }

    private static string? Choose(JsonObject def, JsonNode input)
    {
        foreach (var choice in def["Choices"]!.AsArray().Select(x => x!.AsObject()))
        {
            var value = Select(input, (string)choice["Variable"]!);
            if (choice["StringEquals"] is JsonNode s && value is JsonValue v1 && v1.TryGetValue<string>(out var str) && str == (string)s!)
                return (string)choice["Next"]!;
            if (choice["NumericEquals"] is JsonNode n && value is JsonValue v2 && v2.TryGetValue<double>(out var num) && num == (double)n!)
                return (string)choice["Next"]!;
        }
        return (string?)def["Default"] ?? throw new InvalidOperationException("States.NoChoiceMatched");
    }

    private static JsonNode ApplyResultPath(JsonObject def, JsonNode input, JsonNode? result)
    {
        if (!def.ContainsKey("ResultPath")) return result?.DeepClone() ?? new JsonObject();
        var path = def["ResultPath"];
        if (path is null) return input; // "ResultPath": null keeps the input and discards the result
        var p = (string)path!;
        if (p == "$") return result?.DeepClone() ?? new JsonObject();
        var copy = input.DeepClone().AsObject();
        var parts = p[2..].Split('.');
        var target = copy;
        foreach (var part in parts[..^1])
        {
            if (target[part] is not JsonObject next) { next = new JsonObject(); target[part] = next; }
            target = next;
        }
        target[parts[^1]] = result?.DeepClone();
        return copy;
    }

    private static JsonNode Resolve(JsonObject template, JsonNode input, LocalExecution execution, string? token)
    {
        var result = new JsonObject();
        foreach (var (key, value) in template)
        {
            if (key.EndsWith(".$", StringComparison.Ordinal))
            {
                var path = (string)value!;
                result[key[..^2]] = path switch
                {
                    "$$.Task.Token" => token,
                    "$$.Execution.Name" => execution.Name,
                    _ => Select(input, path)?.DeepClone(),
                };
            }
            else result[key] = value is JsonObject o ? Resolve(o, input, execution, token) : value?.DeepClone();
        }
        return result;
    }

    private static JsonNode? Select(JsonNode input, string path)
    {
        if (path == "$") return input;
        JsonNode? node = input;
        foreach (var part in path[2..].Split('.')) node = node?[part];
        return node;
    }

    private void Stop(LocalExecution execution, string status, string state)
    {
        execution.Status = status;
        execution.FinalState = state;
        execution.StoppedAt = _clock.GetUtcNow();
    }

    private void Fail(LocalExecution execution, string state, string error, JsonNode? input = null)
    {
        Stop(execution, "FAILED", state);
        execution.Error = error;
        execution.FailedState = state;
        execution.FailedStateInput = input?.DeepClone() ?? execution.Data?.DeepClone();
    }
}
