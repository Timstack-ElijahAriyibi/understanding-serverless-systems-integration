using Amazon.CDK;
using BrightHome.Stage13.Infra;

var app = new App();

new Stage13Stack(app, "BrightHome-Stage13", new StackProps
{
    // Deploys to the account and Region your AWS CLI is currently configured for.
    Env = new Amazon.CDK.Environment
    {
        Account = System.Environment.GetEnvironmentVariable("CDK_DEFAULT_ACCOUNT"),
        Region = System.Environment.GetEnvironmentVariable("CDK_DEFAULT_REGION"),
    },
    Description = "BrightHome book, Chapter 13: recover without making things worse (practice account only)",
});

app.Synth();
