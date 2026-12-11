#!/usr/bin/env bash
# Usage: version.sh LANGUAGE
#
# Prints the version in the code of LANGUAGE and fails unless it is a valid version. Based on
# client-version.sh in temporalio/nexus-connector-inbound-http.
#   go:         the connectorVersion constant in go/inbound/mcp_handler.go. Semantic version.
#   python:     python/pyproject.toml. uv rejects a version that is not PEP 440 and prints the
#               normalized form.
#   typescript: typescript/package.json. Semantic version.
set -euo pipefail

cd "$(dirname "$0")/../.."

case "${1:-}" in
  go)
    version=$(sed -nE 's/^[[:space:]]*connectorVersion[[:space:]]*=[[:space:]]*"([^"]*)".*/\1/p' go/inbound/mcp_handler.go)
    if [ "$(printf '%s\n' "$version" | grep -c .)" -ne 1 ]; then
      echo "go/inbound/mcp_handler.go needs exactly one non-empty connectorVersion constant" >&2
      exit 1
    fi
    ;;
  python)
    (cd python && uv version --short)
    exit 0
    ;;
  typescript)
    version=$(node -p 'require("./typescript/package.json").version')
    ;;
  *)
    echo "usage: version.sh go|python|typescript" >&2
    exit 1
    ;;
esac

number='(0|[1-9][0-9]*)'
identifier="($number|[0-9]*[A-Za-z-][0-9A-Za-z-]*)"
version_pattern="^$number\\.$number\\.$number(-$identifier(\\.$identifier)*)?$"
if ! [[ $version =~ $version_pattern ]]; then
  echo "$1 version \"$version\" is not a semantic version like 1.2.3" >&2
  exit 1
fi

printf '%s\n' "$version"
