#!/usr/bin/env bash
set -euo pipefail
scanner="$1"
case "$scanner" in /*) ;; *) scanner="$(pwd)/$scanner" ;; esac
fixture=$(mktemp -d)
trap 'rm -rf "$fixture"' EXIT
cd "$fixture"
git init -q
git config user.email test@example.invalid
git config user.name test
printf 'aws_access_key_id = %s%s\n' 'AKIA' 'Q7VXFM2P4N6RZT3W' > fake.txt
git add fake.txt
git commit -qm 'test: 伪造密钥检测样本'
set +e
"$scanner" git --redact --exit-code 42 . > scan.log 2>&1
result=$?
set -e
if [ "$result" != 42 ]; then
  cat scan.log
  echo "expected fake credential detection, got $result" >&2
  exit 1
fi
echo 'Fake credential commit rejected (exit 42)'
