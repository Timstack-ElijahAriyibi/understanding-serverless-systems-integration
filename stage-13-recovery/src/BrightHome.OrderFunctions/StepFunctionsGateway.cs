using Amazon.StepFunctions;
using Amazon.StepFunctions.Model;
using BrightHome.Orders;

namespace BrightHome.OrderFunctions;

/// <summary>
/// StartExecution, DescribeExecution and SendTaskSuccess (Chapter 9). Each Step Functions
/// answer is translated into the small vocabulary the coordinator and the shipment adapter use.
/// </summary>
public sealed class StepFunctionsGateway(IAmazonStepFunctions sfn, string? stateMachineArn) : IWorkflowStarter, ITaskCallbacks
{
    public async Task<StartResult> StartAsync(string executionName, string inputJson, CancellationToken ct)
    {
        try
        {
            await sfn.StartExecutionAsync(new StartExecutionRequest
            {
                StateMachineArn = Machine,
                Name = executionName,
                Input = inputJson,
            }, ct);
            // For a Standard workflow, the same name and input while the execution is still
            // running returns that execution instead of starting another. Either way, exactly
            // one execution with this name exists now, so both are reported as Started.
            return StartResult.Started;
        }
        catch (ExecutionAlreadyExistsException)
        {
            return StartResult.NameInUse;
        }
    }

    public async Task<string?> GetStatusAsync(string executionName, CancellationToken ct) =>
        (await DescribeAsync(executionName, ct))?.Status?.Value;

    private async Task<DescribeExecutionResponse?> DescribeAsync(string executionName, CancellationToken ct)
    {
        try
        {
            return await sfn.DescribeExecutionAsync(new DescribeExecutionRequest { ExecutionArn = ExecutionArn(executionName) }, ct);
        }
        catch (ExecutionDoesNotExistException) { return null; }
    }

    public async Task<CallbackResult> SendSuccessAsync(string taskToken, string outputJson, CancellationToken ct)
    {
        try
        {
            await sfn.SendTaskSuccessAsync(new SendTaskSuccessRequest { TaskToken = taskToken, Output = outputJson }, ct);
            return CallbackResult.Delivered;
        }
        catch (Exception ex) when (ex is TaskTimedOutException or TaskDoesNotExistException or InvalidTokenException)
        {
            return CallbackResult.TaskClosed;
        }
    }

    /// <summary>arn:aws:states:REGION:ACCOUNT:stateMachine:NAME becomes arn:aws:states:REGION:ACCOUNT:execution:NAME:EXECUTION.</summary>
    public string ExecutionArn(string executionName) =>
        Machine.Replace(":stateMachine:", ":execution:", StringComparison.Ordinal) + ":" + executionName;

    // Only the coordinator starts executions. The workflow's own tasks need SendTaskSuccess,
    // which works from the token alone, so they are not given the state machine's ARN.
    private string Machine => stateMachineArn ?? throw new InvalidOperationException("STATE_MACHINE_ARN is not set");
}

/// <summary>Alerts as structured log lines; a CloudWatch metric filter counts them and an alarm watches the count.</summary>
public sealed class LogAlerts : IAlerts
{
    public void Raise(string kind, string orderId, string detail) =>
        Console.WriteLine($"alert={kind} orderId={orderId} detail=\"{detail}\"");
}
