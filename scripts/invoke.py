#!/usr/bin/env python3
"""Invoke an fnb-gateway Lambda with a JSON payload and print the JSON result.

    scripts/invoke.py fnb-gateway-sandbox-poller '{"action":"status"}'
"""
import json
import sys

import boto3


def invoke(function_name, payload, region=None):
    client = boto3.client("lambda", region_name=region)
    r = client.invoke(FunctionName=function_name, Payload=json.dumps(payload).encode())
    body = r["Payload"].read().decode()
    if r.get("FunctionError"):
        raise SystemExit(f"{function_name} failed: {body}")
    return json.loads(body) if body else None


if __name__ == "__main__":
    print(json.dumps(invoke(sys.argv[1], json.loads(sys.argv[2] if len(sys.argv) > 2 else "{}")), indent=2))
