#!/usr/bin/env bash
# Runs every check for one stage, without deploying anything:
#   1. the chapter's scenarios (business logic, no AWS needed);
#   2. the automated tests (Lambda handlers, and AWS SDK code against a local
#      AWS imitation if BRIGHTHOME_AWS_ENDPOINT is set; see below);
#   3. publishing the Lambda code;
#   4. "cdk synth", which turns the CDK app into a CloudFormation template.
#
#   scripts/check-stage.sh stage-04-remember-the-order
#
# For step 2's AWS tests, start moto (an open-source local imitation of AWS APIs):
#   pip install "moto[server]" && moto_server -p 5001 &
#   export BRIGHTHOME_AWS_ENDPOINT=http://127.0.0.1:5001
# moto is not AWS. Passing tests show the SDK calls are well formed and behave as
# designed there; only a deployment to a practice account shows behavior on AWS.
#
# Needs: .NET 10 SDK, Node.js, and the AWS CDK CLI. The versions CI uses, and that these stages
# were checked with: aws-cdk 2.1152.0 (npm install -g aws-cdk@2.1152.0) and
# moto 5.2.7 (pip install "moto[server]==5.2.7").
set -euo pipefail
stage=${1:?usage: scripts/check-stage.sh STAGE_FOLDER}
cd "$(dirname "$0")/../$stage"
num=$(printf '%s' "$stage" | sed -E 's/^stage-([0-9]+).*/\1/')

for tool in dotnet cdk; do
  command -v "$tool" >/dev/null || { echo "ERROR: $tool is not installed (see the comments at the top of this script)." >&2; exit 1; }
done

echo "== 1. Scenarios"
dotnet run --project "scenarios/BrightHome.Stage${num}.Scenarios"

echo "== 2. Tests"
if [ -n "${BRIGHTHOME_AWS_ENDPOINT:-}" ] && ! curl -s --max-time 5 -o /dev/null "$BRIGHTHOME_AWS_ENDPOINT"; then
  echo "ERROR: BRIGHTHOME_AWS_ENDPOINT is set to $BRIGHTHOME_AWS_ENDPOINT, but nothing answers there. Start moto first." >&2
  exit 1
fi
if [ -z "${BRIGHTHOME_AWS_ENDPOINT:-}" ]; then
  if [ "${CI:-}" = "true" ]; then
    echo "ERROR: BRIGHTHOME_AWS_ENDPOINT must be set in CI, so the AWS SDK tests really run." >&2
    exit 1
  fi
  echo "WARNING: BRIGHTHOME_AWS_ENDPOINT is not set. The AWS SDK tests will be reported"
  echo "         as skipped: they did not run."
fi
BRIGHTHOME_DYNAMODB_ENDPOINT=${BRIGHTHOME_AWS_ENDPOINT:-} dotnet test tests/BrightHome.OrderFunctions.Tests --nologo

echo "== 3. Publish Lambda code"
./build.sh

echo "== 4. Synthesize CloudFormation template"
cdk synth --quiet --no-notices >/dev/null
echo "Template written to $stage/cdk.out/"
echo "All checks passed for $stage."
