using Amazon.CDK;
using BrightHome.Stage14.Infra;

var app = new App();

new Stage14Stack(app, "BrightHome-Stage14", new StackProps
{
    // Deploys to the account and Region your AWS CLI is currently configured for.
    Env = new Amazon.CDK.Environment
    {
        Account = System.Environment.GetEnvironmentVariable("CDK_DEFAULT_ACCOUNT"),
        Region = System.Environment.GetEnvironmentVariable("CDK_DEFAULT_REGION"),
    },
    Description = "BrightHome book, Chapter 14: from development to production (practice account only)",
});

app.Synth();
