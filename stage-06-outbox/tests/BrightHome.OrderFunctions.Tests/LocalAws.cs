namespace BrightHome.OrderFunctions.Tests;

/// <summary>
/// The AWS SDK tests need a local AWS imitation such as moto (see AwsIntegrationTests).
/// Without one, a test is reported as skipped, never as passed. In CI (CI=true) it fails
/// instead, so a build cannot pass without these tests having run.
/// </summary>
internal static class LocalAws
{
    public static void Require(string? endpoint)
    {
        if (endpoint is not null) return;
        if (Environment.GetEnvironmentVariable("CI") == "true")
            Assert.Fail("BRIGHTHOME_DYNAMODB_ENDPOINT is not set. CI must run the AWS SDK tests against moto.");
        throw new SkipException("BRIGHTHOME_DYNAMODB_ENDPOINT is not set. Start moto and set it to run this test.");
    }
}
