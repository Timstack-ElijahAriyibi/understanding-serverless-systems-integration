using Amazon.CDK;
using BrightHome.Stage06.Infra;

var app = new App();

new Stage06Stack(app, "BrightHome-Stage06", new StackProps
{
    // Deploys to the account and Region your AWS CLI is currently configured for.
    Env = new Amazon.CDK.Environment
    {
        Account = System.Environment.GetEnvironmentVariable("CDK_DEFAULT_ACCOUNT"),
        Region = System.Environment.GetEnvironmentVariable("CDK_DEFAULT_REGION"),
    },
    Description = "BrightHome book, Chapter 6: save the order and the news together (practice account only)",
});

app.Synth();
