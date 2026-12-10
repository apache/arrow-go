#!/usr/bin/env bash
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

set -eu

SOURCE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SOURCE_TOP_DIR="$(cd "${SOURCE_DIR}/../../" && pwd)"

if [ "$#" -ne 2 ]; then
  echo "Usage: $0 <version> <rc>"
  echo " e.g.: $0 0.1.0 1"
  exit 1
fi

version=$1
rc=$2

if ! [[ "${version}" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  echo "The version must be MAJOR.MINOR.PATCH: ${version}"
  exit 1
fi

: "${RELEASE_DEFAULT:=1}"
: "${RELEASE_PULL:=${RELEASE_DEFAULT}}"
: "${RELEASE_PUSH_TAG:=${RELEASE_DEFAULT}}"
: "${RELEASE_SIGN:=${RELEASE_DEFAULT}}"
: "${RELEASE_UPLOAD:=${RELEASE_DEFAULT}}"

cd "${SOURCE_TOP_DIR}"

if [ "${RELEASE_PULL}" -gt 0 ] || [ "${RELEASE_PUSH_TAG}" -gt 0 ]; then
  git_origin_url="$(git remote get-url origin)"
  if [ "${git_origin_url}" != "git@github.com:apache/arrow-go.git" ]; then
    echo "This script must be ran with working copy of apache/arrow-go."
    echo "The origin's URL: ${git_origin_url}"
    exit 1
  fi
fi

if [ "${RELEASE_PULL}" -gt 0 ]; then
  echo "Ensure using the latest commit"
  git checkout main
  git pull --rebase --prune
fi

# Users get the module's dependencies from its go.mod, so a release must not
# depend on unreleased Arrow Go code.
if grep -Eq '^[[:space:]]*replace([[:space:]]|\()' substrait/go.mod; then
  echo "substrait/go.mod must not have replace directives."
  exit 1
fi
arrow_go_version=$(awk '$1 ~ /^github\.com\/apache\/arrow-go\/v[0-9]+$/ { print $2 }' substrait/go.mod)
if ! [[ "${arrow_go_version}" =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  echo "substrait/go.mod must require a released Arrow Go version, not ${arrow_go_version:-none}."
  exit 1
fi

rc_tag="substrait/v${version}-rc${rc}"
if [ "${RELEASE_PUSH_TAG}" -gt 0 ]; then
  echo "Tagging for RC: ${rc_tag}"
  git tag -a -m "Substrait ${version} RC${rc}" "${rc_tag}"
  git push origin "${rc_tag}"
fi

rc_hash="$(git rev-list --max-count=1 "${rc_tag}")"

id="apache-arrow-go-substrait-${version}"
tar_gz="${id}.tar.gz"

git_origin_url="$(git remote get-url origin)"
repository="${git_origin_url#*github.com?}"
repository="${repository%.git}"

if [ "${RELEASE_SIGN}" -gt 0 ]; then
  echo "Looking for GitHub Actions workflow on ${repository}:${rc_tag}"
  run_id=""
  while [ -z "${run_id}" ]; do
    echo "Waiting for run to start..."
    run_id=$(gh run list \
      --repo "${repository}" \
      --workflow=substrait_rc.yml \
      --json 'databaseId,event,headBranch,status' \
      --jq ".[] | select(.event == \"push\" and .headBranch == \"${rc_tag}\") | .databaseId")
    sleep 1
  done

  echo "Found GitHub Actions workflow with ID: ${run_id}"
  gh run watch --repo "${repository}" --exit-status "${run_id}"

  echo "Downloading .tar.gz from GitHub Releases"
  gh release download "${rc_tag}" \
    --dir . \
    --pattern "${tar_gz}" \
    --repo "${repository}" \
    --clobber

  echo "Signing tar.gz and creating checksums"
  rm -f "${tar_gz}.asc"
  gpg --armor --output "${tar_gz}.asc" --detach-sig "${tar_gz}"
fi

if [ "${RELEASE_UPLOAD}" -gt 0 ]; then
  echo "Uploading signature"
  gh release upload "${rc_tag}" \
    --clobber \
    --repo "${repository}" \
    "${tar_gz}.asc"
fi

gh release download "${rc_tag}" \
  --dir . \
  --pattern "${tar_gz}.sha512" \
  --repo "${repository}" \
  --clobber

SOURCE_TARBALL_HASH=$(awk '{print $1}' "${tar_gz}.sha512")
rm -f "${tar_gz}.sha512"

echo "Draft email for dev@arrow.apache.org mailing list"
echo ""
echo "---------------------------------------------------------"
cat <<MAIL
To: dev@arrow.apache.org
Subject: [VOTE][Go] Release Apache Arrow Go Substrait ${version} RC${rc}

Hi,

I would like to propose the following release candidate (RC${rc}) of
Apache Arrow Go Substrait version ${version}. This is the
github.com/apache/arrow-go/substrait Go module, which is released
separately from Apache Arrow Go. It depends on Apache Arrow Go
${arrow_go_version}.

This release candidate is based on commit:
${rc_hash} [1]

The source release rc${rc} is hosted at [2].

This is not a permanent URL. If the RC is accepted, it will be moved to
the final release location. The SHA512 hash of the source tarball is:
${SOURCE_TARBALL_HASH}.

The release candidate can also be used as a Go module dependency:

  go get github.com/apache/arrow-go/substrait@v${version}-rc${rc}

Please download, verify checksums and signatures, run the unit tests,
and vote on the release. See [3] for how to validate a release candidate.

The vote will be open for at least 72 hours.

[ ] +1 Release this as Apache Arrow Go Substrait ${version}
[ ] +0
[ ] -1 Do not release this as Apache Arrow Go Substrait ${version} because...

[1]: https://github.com/apache/arrow-go/tree/${rc_hash}/substrait
[2]: https://github.com/apache/arrow-go/releases/tag/${rc_tag}
[3]: https://github.com/apache/arrow-go/blob/main/dev/release/README.md#verify-a-substrait-rc
MAIL
echo "---------------------------------------------------------"
