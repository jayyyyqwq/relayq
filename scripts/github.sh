#!/usr/bin/env bash
# Create the GitHub repository for this project and push it.
#   ./scripts/github.sh
#   VISIBILITY=private ./scripts/github.sh
# Stops if a check fails and asks before pushing.
set -euo pipefail
cd "$(dirname "$0")/.."

REPO="${REPO:-$(basename "$PWD")}"
VISIBILITY="${VISIBILITY:-public}"
BRANCH="${BRANCH:-main}"
DESCRIPTION="Durable job queue on Postgres in Go. Leases with fencing tokens, retries with backoff, a database-enforced state machine, tested by killing workers."
TOPICS=(go golang postgres job-queue background-jobs skip-locked distributed-systems backend)

fail() { echo "stop: $*" >&2; exit 1; }

command -v git >/dev/null || fail "git is not installed"
command -v gh  >/dev/null || fail "GitHub CLI is not installed (https://cli.github.com)"
gh auth status >/dev/null 2>&1 || fail "not logged in, run: gh auth login"
[ -n "$(git config user.name || true)" ]  || fail "set git user.name first"
[ -n "$(git config user.email || true)" ] || fail "set git user.email first"

OWNER="$(gh api user --jq .login)"

[ -f .gitignore ] || fail "missing .gitignore"
grep -qxF '.env' .gitignore || fail ".gitignore must list .env"
if git rev-parse --git-dir >/dev/null 2>&1 && git ls-files --error-unmatch .env >/dev/null 2>&1; then
  fail ".env is tracked by git"
fi

# Capture matches first. Piping grep into `grep -q` under pipefail can pass by accident (SIGPIPE).
SKIP=(--exclude-dir=.git --exclude-dir=target --exclude-dir=.venv --exclude-dir=node_modules --exclude=github.sh)
secret_hits="$(grep -rIlE '(sk-or-v1-[A-Za-z0-9]{20,}|sk-ant-[A-Za-z0-9_-]{20,}|ghp_[A-Za-z0-9]{30,}|gho_[A-Za-z0-9]{30,}|github_pat_[A-Za-z0-9_]{30,}|AKIA[0-9A-Z]{16}|-----BEGIN [A-Z ]*PRIVATE KEY-----)' "${SKIP[@]}" . || true)"
[ -z "$secret_hits" ] || fail "something that looks like a real key is in: $secret_hits"

attribution_pattern='co-authored-by|generated with|clau''de|anth''ropic|co''dex'
ai_hits="$(grep -rIliE "$attribution_pattern" "${SKIP[@]}" . || true)"
[ -z "$ai_hits" ] || fail "AI attribution text found in: $ai_hits"

if git rev-parse HEAD >/dev/null 2>&1; then
  history_hits="$(git log --format=%B | grep -iE "$attribution_pattern" || true)"
  [ -z "$history_hits" ] || fail "existing commit messages contain AI attribution"
fi

echo "repo:        ${OWNER}/${REPO} (${VISIBILITY})"
echo "branch:      ${BRANCH}"
echo "description: ${DESCRIPTION}"
read -r -p "Create it and push? [y/N] " answer
[ "$answer" = "y" ] || [ "$answer" = "Y" ] || { echo "cancelled"; exit 0; }

if ! git rev-parse --git-dir >/dev/null 2>&1; then
  git init -b "$BRANCH"
fi

git add -A
git update-index --chmod=+x scripts/setup.sh scripts/run.sh scripts/github.sh
if ! git rev-parse HEAD >/dev/null 2>&1; then
  git commit -m "feat: initial release"
fi

gh repo create "${REPO}" "--${VISIBILITY}" \
  --description "${DESCRIPTION}" \
  --source=. --remote=origin --push

for topic in "${TOPICS[@]}"; do
  gh repo edit "${OWNER}/${REPO}" --add-topic "$topic" >/dev/null
done

echo "done: https://github.com/${OWNER}/${REPO}"
