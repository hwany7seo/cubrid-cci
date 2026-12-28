#!/bin/bash
#
#  Copyright 2016 CUBRID Corporation
#
#   Licensed under the Apache License, Version 2.0 (the "License");
#   you may not use this file except in compliance with the License.
#   You may obtain a copy of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
#   Unless required by applicable law or agreed to in writing, software
#   distributed under the License is distributed on an "AS IS" BASIS,
#   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#   See the License for the specific language governing permissions and
#   limitations under the License.
#
# keep-logs.sh <dir> [last]
#
# Adds the files of <dir> to the branch LOG_BRANCH of the private repository LOG_REPO. Every run has
# its own branch without history, so deleting the branch also gives up its logs. Several jobs of a
# run may add to the same branch at once.
#
# With `last`, also shows the link and deletes this repository's branches older than LOG_DAYS.
# LOG_BRANCH is <repository>/<YYYY-MM-DD>_<run>-<attempt>.
#
# Logs that could not be kept are a warning, not a failure of the tests.

set -euo pipefail
src=$(realpath -m "$1")
last=${2:-}
warn() { echo "::warning title=Logs::the logs were not kept: $1"; exit 0; }

[ -d "$src" ] || warn "there is no $1"
[ -n "${LOG_DEPLOY_KEY:-}" ] || warn "the secret LOG_DEPLOY_KEY is not set"
# What is private must not reach a repository that everyone can read.
url=${LOG_URL:-git@github.com:$LOG_REPO.git}
if [ -z "${LOG_URL:-}" ]; then
  code=$(curl -s --retry 3 -o /dev/null -w '%{http_code}' "https://github.com/$LOG_REPO") || code=none
  [ "$code" = 404 ] || warn "$LOG_REPO does not look private (HTTP $code)"
fi

tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
(umask 077; printf '%s\n' "$LOG_DEPLOY_KEY" > "$tmp/key")
echo "$GITHUB_HOST_KEY" > "$tmp/known_hosts"
export GIT_SSH_COMMAND="ssh -i $tmp/key -o IdentitiesOnly=yes -o UserKnownHostsFile=$tmp/known_hosts"
export GIT_AUTHOR_NAME="driver CI" GIT_AUTHOR_EMAIL=ci@localhost
export GIT_COMMITTER_NAME="driver CI" GIT_COMMITTER_EMAIL=ci@localhost

# GitHub does not show big files, and refuses those over 100 MB. CTP traces compress to a twentieth.
find "$src" -type f -size +5M -exec gzip {} +
du -sh "$src" | cut -f1

kept=
for try in $(seq 1 12); do
  rm -rf "$tmp/repo"
  git init -q "$tmp/repo"
  cd "$tmp/repo"
  git remote add origin "$url"
  # Fails when no job has made the branch yet; if it fails for another reason, the push is refused.
  if git fetch -q --depth 1 origin "refs/heads/$LOG_BRANCH" 2>/dev/null; then
    git checkout -q --detach FETCH_HEAD
  fi
  cp -r "$src/." .
  git add -A -f
  git commit -q --allow-empty -m "$LOG_BRANCH"
  if git push -q origin "HEAD:refs/heads/$LOG_BRANCH" 2> "$tmp/err"; then kept=1; break; fi
  sleep $((RANDOM % 5 + 1))
done
[ -n "$kept" ] || { cat "$tmp/err"; warn "the push to $LOG_REPO failed"; }
[ "$last" = last ] || exit 0

link="https://github.com/$LOG_REPO/tree/$LOG_BRANCH"
echo "::notice title=Logs (private)::$link"
echo "Logs, for those who can read $LOG_REPO: $link" >> "$GITHUB_STEP_SUMMARY"

oldest=$(date -u -d "${LOG_DAYS:-30} days ago" +%F)
prefix=${LOG_BRANCH%%/*}
old=()
while read -r _ ref; do
  [[ "$ref" =~ ^refs/heads/$prefix/([0-9]{4}-[0-9]{2}-[0-9]{2})_[0-9]+-[0-9]+$ ]] || continue
  if [[ "${BASH_REMATCH[1]}" < "$oldest" ]]; then old+=(":$ref"); fi
done < <(git ls-remote origin "refs/heads/$prefix/*")
if [ ${#old[@]} -gt 0 ]; then
  echo "deleting ${#old[@]} branches from before $oldest"
  git push -q origin "${old[@]}" || echo "::warning title=Logs::old logs were not deleted"
fi
