using System.Reflection;
using System.Text.Json.Nodes;
using BrightHome.Orders;

namespace BrightHome.OrderFunctions.Tests;

/// <summary>
/// Checks the state machine definition against the code, so a renamed function or exception
/// is caught before deployment: every state it moves to exists, every Lambda function it
/// calls has a handler, and every error name it retries or catches is an error the code
/// can actually raise.
/// </summary>
public class StateMachineDefinitionTests
{
    private static readonly JsonObject Definition = JsonNode.Parse(File.ReadAllText(Path.Combine(StageRoot(), "workflow", "order-process.asl.json")))!.AsObject();
    private static JsonObject States => Definition["States"]!.AsObject();

    [Fact]
    public void Every_transition_points_at_a_state_that_exists()
    {
        var names = States.Select(s => s.Key).ToHashSet();
        var targets = States.SelectMany(s => Targets(s.Value!.AsObject())).Append((string)Definition["StartAt"]!);
        Assert.All(targets, t => Assert.Contains(t, names));
    }

    [Fact]
    public void Every_function_the_workflow_calls_has_a_handler()
    {
        var handlers = typeof(Functions).GetMethods(BindingFlags.Public | BindingFlags.Instance).Select(m => m.Name).ToHashSet();
        var called = States.Select(s => (string?)s.Value!["Parameters"]?["FunctionName"]).OfType<string>()
            .Select(f => f.Trim('$', '{', '}').Replace("Arn", "", StringComparison.Ordinal)).Distinct().ToList();
        Assert.NotEmpty(called);
        Assert.All(called, f => Assert.Contains(f, handlers));
    }

    [Fact]
    public void Every_error_it_handles_is_one_the_code_can_raise()
    {
        var exceptions = typeof(OrderWorkflowTasks).Assembly.GetTypes().Where(t => typeof(Exception).IsAssignableFrom(t)).Select(t => t.Name).ToHashSet();
        var handled = States.SelectMany(s => Rules(s.Value!.AsObject())).Where(e => !e.StartsWith("States.", StringComparison.Ordinal) && !e.StartsWith("Lambda.", StringComparison.Ordinal)).Distinct().ToList();
        Assert.NotEmpty(handled);
        Assert.All(handled, e => Assert.Contains(e, exceptions));
    }

    [Fact]
    public void Only_the_dispatch_wait_uses_a_task_token_and_it_has_the_48_hour_timeout()
    {
        var waiting = States.Where(s => ((string?)s.Value!["Resource"])?.EndsWith(".waitForTaskToken", StringComparison.Ordinal) == true).ToList();
        var (name, state) = Assert.Single(waiting);
        Assert.Equal("WaitForDispatch", name);
        Assert.Equal(48 * 60 * 60, (int)state!["TimeoutSeconds"]!);
    }

    private static IEnumerable<string> Targets(JsonObject state)
    {
        foreach (var key in new[] { "Next", "Default" }) if (state[key] is JsonNode n) yield return (string)n!;
        foreach (var c in state["Choices"]?.AsArray() ?? []) yield return (string)c!["Next"]!;
        foreach (var c in state["Catch"]?.AsArray() ?? []) yield return (string)c!["Next"]!;
    }

    private static IEnumerable<string> Rules(JsonObject state) =>
        (state["Retry"]?.AsArray() ?? []).Concat(state["Catch"]?.AsArray() ?? [])
            .SelectMany(r => r!["ErrorEquals"]!.AsArray().Select(e => (string)e!));

    private static string StageRoot()
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null && !File.Exists(Path.Combine(dir.FullName, "workflow", "order-process.asl.json"))) dir = dir.Parent;
        return dir?.FullName ?? throw new InvalidOperationException("stage root not found");
    }
}
