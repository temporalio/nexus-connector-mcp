#!/usr/bin/env bash
# Usage: check-release-branch.sh
#
# Fails unless HEAD is on origin/main or on an origin/release/* branch. A release must come from a
# commit that one of these branches contains. The checkout needs the full history and all branches
# (actions/checkout with fetch-depth: 0).
set -euo pipefail

for branch in origin/main $(git for-each-ref --format='%(refname:short)' 'refs/remotes/origin/release/*'); do
  if git merge-base --is-ancestor HEAD "$branch"; then
    exit 0
  fi
done

echo "Commit $(git rev-parse HEAD) is not on main or a release/* branch" >&2
exit 1
