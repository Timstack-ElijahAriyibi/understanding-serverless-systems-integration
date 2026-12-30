#!/usr/bin/env bash
# Publishes the Lambda code into build/order-functions, where the CDK stack expects it.
set -euo pipefail
cd "$(dirname "$0")"
rm -rf build/order-functions
dotnet publish src/BrightHome.OrderFunctions/BrightHome.OrderFunctions.csproj \
  --configuration Release --output build/order-functions
echo "Published to build/order-functions"
