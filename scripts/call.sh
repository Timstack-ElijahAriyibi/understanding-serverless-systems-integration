#!/usr/bin/env bash
# Sends a request to a deployed BrightHome stage API, signed with your AWS credentials.
#
#   scripts/call.sh METHOD URL CUSTOMER_ID [JSON_FILE]
#
# Examples:
#   scripts/call.sh POST "$API_URL/orders" C2207 requests/01-mara-order.json
#   scripts/call.sh GET  "$API_URL/orders/BH1042" C2207
#
# Why signing? The practice APIs use AWS IAM authorization, so only someone with
# credentials for your AWS account can call them. curl's --aws-sigv4 option adds
# the signature. CUSTOMER_ID goes in the x-demo-customer-id header, a teaching
# stand-in for customer sign-in that the Chapter 11 stage replaces.
#
# Needs: AWS CLI v2 (configured), and curl 7.75 or later.
set -euo pipefail

if [ $# -lt 3 ]; then
  sed -n '2,8p' "$0"; exit 2
fi

method=$1 url=$2 customer=$3 file=${4:-}

region=$(printf '%s' "$url" | sed -nE 's#^https://[^.]+\.execute-api\.([a-z0-9-]+)\.amazonaws\.com.*#\1#p')
if [ -z "$region" ]; then
  echo "Could not work out the AWS Region from: $url" >&2; exit 2
fi

# Load temporary credentials from whatever profile the AWS CLI is using.
eval "$(aws configure export-credentials --format env)"

args=(--silent --show-error --request "$method"
      --aws-sigv4 "aws:amz:${region}:execute-api"
      --user "${AWS_ACCESS_KEY_ID}:${AWS_SECRET_ACCESS_KEY}"
      --header "x-demo-customer-id: ${customer}"
      --write-out '\nHTTP status %{http_code}\n')
if [ -n "${AWS_SESSION_TOKEN:-}" ]; then
  args+=(--header "x-amz-security-token: ${AWS_SESSION_TOKEN}")
fi
if [ -n "$file" ]; then
  args+=(--header "content-type: application/json" --data-binary "@${file}")
fi

curl "${args[@]}" "$url"
