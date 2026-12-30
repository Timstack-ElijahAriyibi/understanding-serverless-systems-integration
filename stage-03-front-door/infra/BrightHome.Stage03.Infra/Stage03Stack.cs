using Amazon.CDK;
using Amazon.CDK.AWS.Apigatewayv2;
using Amazon.CDK.AWS.Lambda;
using Amazon.CDK.AWS.Logs;
using Amazon.CDK.AwsApigatewayv2Authorizers;
using Amazon.CDK.AwsApigatewayv2Integrations;
using Constructs;
using HttpMethod = Amazon.CDK.AWS.Apigatewayv2.HttpMethod;

namespace BrightHome.Stage03.Infra;

/// <summary>
/// Chapter 3's design: an HTTP API front door routing POST /orders to one
/// Lambda function. There is no database: nothing is remembered.
/// </summary>
public sealed class Stage03Stack : Stack
{
    public Stage03Stack(Construct scope, string id, IStackProps props) : base(scope, id, props)
    {
        var logs = new LogGroup(this, "ReceiveOrderLogs", new LogGroupProps
        {
            Retention = RetentionDays.ONE_WEEK,
            RemovalPolicy = RemovalPolicy.DESTROY,
        });

        var receiveOrder = new Function(this, "ReceiveOrder", new FunctionProps
        {
            Runtime = Runtime.DOTNET_10,
            Handler = "BrightHome.OrderFunctions::BrightHome.OrderFunctions.Functions::ReceiveOrder",
            Code = Code.FromAsset("build/order-functions"),
            MemorySize = 512,
            // Well under the HTTP API's 30-second limit (Chapter 3).
            Timeout = Duration.Seconds(10),
            LogGroup = logs,
        });
        // No permission grants: this function touches no other AWS resource.

        var api = new HttpApi(this, "OrdersApi", new HttpApiProps
        {
            ApiName = "brighthome-stage03",
            // Every route requires a request signed with AWS credentials, so the API
            // is not open to the whole internet while you practice (see README).
            DefaultAuthorizer = new HttpIamAuthorizer(),
        });

        api.AddRoutes(new AddRoutesOptions
        {
            Path = "/orders",
            Methods = [HttpMethod.POST],
            Integration = new HttpLambdaIntegration("ReceiveOrderIntegration", receiveOrder),
        });

        new CfnOutput(this, "ApiUrl", new CfnOutputProps { Value = api.ApiEndpoint });
    }
}
