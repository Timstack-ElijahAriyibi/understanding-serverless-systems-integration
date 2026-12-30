using Amazon.CDK;
using BrightHome.Stage09.Infra;

var app = new App();

new Stage09Stack(app, "BrightHome-Stage09", new StackProps
{
    // Deploys to the account and Region your AWS CLI is currently configured for.
    Env = new Amazon.CDK.Environment
    {
        Account = System.Environment.GetEnvironmentVariable("CDK_DEFAULT_ACCOUNT"),
        Region = System.Environment.GetEnvironmentVariable("CDK_DEFAULT_REGION"),
    },
    Description = "BrightHome book, Chapter 9: put dependent steps in the right order (practice account only)",
});

app.Synth();
