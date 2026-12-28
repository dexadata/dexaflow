#!/usr/bin/env bash
# release-check-public.sh: proves a published GHCR image can be pulled
# without credentials.
#
#   scripts/release-check-public.sh <owner/name> <tag>
#   scripts/release-check-public.sh --packages <tag> [<owner>]
#   scripts/release-check-public.sh --self-test
#
# A package GHCR creates on its first push can start out private, and every
# check in release.yaml runs logged in, so a private image passes all of them
# while every user's pull fails with "denied". dexaflow-cli (#1708) is the
# image pipelines pull with no login at all. This asks the registry the way an
# anonymous client does: an anonymous pull token, then the manifest.
#
# --packages checks every package a release publishes (PACKAGES below), not
# one tag: visibility belongs to the package, so it lists the package's tags
# anonymously. dexaflow-engine (v0.6.4-rc.1) is the package that showed the
# gap: it is published by its own workflow and nothing checked it. A package
# added to a release workflow goes into PACKAGES too.
#
# On an rc a private image is a warning: the first rc of a new image is the
# run that creates the package, and nobody can make it public before it
# exists (RELEASING.md says when to). On a GA it fails the job, and the gate
# retracts the release.
#
# Needs: curl, python3. REGISTRY defaults to ghcr.io.
set -euo pipefail

die() { printf 'error: %s\n' "$*" >&2; exit 2; }

# Every GHCR package a release tag publishes or promotes: release.yaml
# (GoReleaser, migrate-image, runtime-image, runtime-data-image, the legacy
# leoflow-* names), promote (both charts) and release-engine.yaml.
PACKAGES="dexaflow-server dexaflow-mcp dexaflow-cli dexaflow-migrate dexaflow-runtime
dexaflow-engine leoflow-server leoflow-migrate leoflow-runtime charts/dexaflow charts/leoflow"

# anonymous_token <owner/name>: an anonymous pull token, empty when the
# registry hands out none.
anonymous_token() {
	curl -fsS "https://${REGISTRY:-ghcr.io}/token?scope=repository:$1:pull" 2>/dev/null \
		| python3 -c 'import json,sys; print(json.load(sys.stdin).get("token", ""))' 2>/dev/null || true
}

# anonymous_status <owner/name> <tag>: the HTTP status of an anonymous
# manifest read, or 000 when the registry hands out no anonymous token.
anonymous_status() {
	local repo="$1" tag="$2" registry="${REGISTRY:-ghcr.io}" token
	token="$(anonymous_token "$repo")"
	[ -n "$token" ] || { echo 000; return; }
	curl -s -o /dev/null -w '%{http_code}' \
		-H "Authorization: Bearer ${token}" \
		-H "Accept: application/vnd.oci.image.index.v1+json, application/vnd.docker.distribution.manifest.list.v2+json" \
		"https://${registry}/v2/${repo}/manifests/${tag}"
}

check() { # <owner/name> <tag>
	local repo="$1" tag="$2" status
	[[ "$repo" =~ ^[a-z0-9._-]+/[a-z0-9._-]+$ ]] || die "not an owner/name: $repo"
	[[ "$tag" =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-rc\.[0-9]+)?$ ]] || die "not a release tag: $tag"
	status="$(anonymous_status "$repo" "$tag")"
	if [ "$status" = 200 ]; then
		echo "ghcr.io/${repo}:${tag} is public (anonymous pull: 200)"
		return 0
	fi
	if [[ "$tag" == *-rc.* ]]; then
		echo "::warning::ghcr.io/${repo}:${tag} cannot be pulled without credentials (anonymous pull: ${status}). Make the package public before the GA (RELEASING.md); the GA fails here otherwise."
		return 0
	fi
	echo "::error::ghcr.io/${repo}:${tag} cannot be pulled without credentials (anonymous pull: ${status}): the package is private or missing. Make it public (RELEASING.md), then re-run this job."
	return 1
}

# anonymous_list_status <owner/name>: the HTTP status of an anonymous tag
# list, or 000 when the registry hands out no anonymous token.
anonymous_list_status() {
	local repo="$1" token
	token="$(anonymous_token "$repo")"
	[ -n "$token" ] || { echo 000; return; }
	curl -s -o /dev/null -w '%{http_code}' \
		-H "Authorization: Bearer ${token}" \
		"https://${REGISTRY:-ghcr.io}/v2/${repo}/tags/list?n=1"
}

# settings_url <owner> <name>: where "Change visibility" is for a package.
settings_url() {
	printf 'https://github.com/orgs/%s/packages/container/%s/settings' "$1" "${2//\//%2F}"
}

check_packages() { # <tag> [<owner>]
	local tag="$1" owner="${2:-dexadata}" name status bad=""
	[[ "$tag" =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-rc\.[0-9]+)?$ ]] || die "not a release tag: $tag"
	[[ "$owner" =~ ^[a-z0-9._-]+$ ]] || die "not an owner: $owner"
	for name in $PACKAGES; do
		status="$(anonymous_list_status "$owner/$name")"
		if [ "$status" = 200 ]; then
			echo "ghcr.io/$owner/$name is public"
		else
			echo "ghcr.io/$owner/$name cannot be read without credentials (anonymous tag list: $status): $(settings_url "$owner" "$name")"
			bad="$bad $name"
		fi
	done
	[ -z "$bad" ] && return 0
	if [[ "$tag" == *-rc.* ]]; then
		echo "::warning::not public:$bad. Make each package public before the GA (RELEASING.md, \"A new image\"); the GA fails here otherwise."
		return 0
	fi
	echo "::error::not public:$bad. Make each package public (RELEASING.md, \"A new image\"), then re-run this job."
	return 1
}

self_test() {
	local fail=0 tmp out rc
	tmp="$(mktemp -d)"
	# shellcheck disable=SC2064 # expand tmp now.
	trap "rm -rf '$tmp'" EXIT
	cat >"$tmp/curl" <<'SH'
#!/bin/sh
for a in "$@"; do case "$a" in *token\?scope=*) [ "$FAKE_TOKEN" = none ] && exit 22; echo '{"token":"t"}'; exit 0 ;; esac; done
printf '%s' "$FAKE_STATUS"
SH
	chmod +x "$tmp/curl"
	_case() { # <name> <want rc> <want substring> <status> <token> <tag>
		rc=0
		out="$(PATH="$tmp:$PATH" FAKE_STATUS="$4" FAKE_TOKEN="$5" bash "${BASH_SOURCE[0]}" dexadata/dexaflow-cli "$6" 2>&1)" || rc=$?
		if [ "$rc" = "$2" ] && [[ "$out" == *"$3"* ]]; then printf '  ok   %s\n' "$1"
		else printf '  FAIL %s\n    rc %s (want %s): %s\n' "$1" "$rc" "$2" "$out"; fail=1; fi
	}
	_case "a public image passes" 0 "is public" 200 t v1.2.3
	_case "a private image fails a GA" 1 "::error::" 401 t v1.2.3
	_case "a missing manifest fails a GA" 1 "::error::" 404 t v1.2.3
	_case "no anonymous token fails a GA" 1 "anonymous pull: 000" 200 none v1.2.3
	_case "a private image warns on an rc" 0 "::warning::" 401 t v1.2.3-rc.1
	_case "a bad tag is refused" 2 "not a release tag" 200 t latest
	# --packages: FAKE_PRIVATE names the packages whose tag list is denied.
	cat >"$tmp/curl" <<'SH'
#!/bin/sh
for a in "$@"; do case "$a" in *token\?scope=*) echo '{"token":"t"}'; exit 0 ;; esac; done
for a in "$@"; do case "$a" in */tags/list*)
	for p in $FAKE_PRIVATE; do case "$a" in */v2/dexadata/$p/tags/list*) printf 401; exit 0 ;; esac; done
	printf 200; exit 0 ;; esac; done
printf 404
SH
	chmod +x "$tmp/curl"
	_pkgs() { # <name> <want rc> <want substring> <private> <tag>
		rc=0
		out="$(PATH="$tmp:$PATH" FAKE_PRIVATE="$4" bash "${BASH_SOURCE[0]}" --packages "$5" 2>&1)" || rc=$?
		if [ "$rc" = "$2" ] && [[ "$out" == *"$3"* ]]; then printf '  ok   %s\n' "$1"
		else printf '  FAIL %s\n    rc %s (want %s): %s\n' "$1" "$rc" "$2" "$out"; fail=1; fi
	}
	_pkgs "every package public passes" 0 "ghcr.io/dexadata/dexaflow-engine is public" "" v1.2.3
	_pkgs "a private package fails a GA" 1 "::error::not public: dexaflow-engine" dexaflow-engine v1.2.3
	_pkgs "a private package warns on an rc" 0 "::warning::not public: dexaflow-engine" dexaflow-engine v1.2.3-rc.1
	_pkgs "a private chart names its settings page" 1 "packages/container/charts%2Fdexaflow/settings" charts/dexaflow v1.2.3
	_pkgs "a bad tag is refused" 2 "not a release tag" "" latest
	# Every image the published images page lists is checked.
	local doc name missing=""
	doc="$(dirname "${BASH_SOURCE[0]}")/../website/content/reference/published-images.md"
	if [ -f "$doc" ]; then
		local all=" ${PACKAGES//$'\n'/ } "
		# shellcheck disable=SC2016 # the backticks are markdown, not shell.
		while IFS= read -r name; do
			[[ "$all" == *" $name "* ]] || missing="$missing $name"
		done < <(grep -oE '^\| `(oci://)?ghcr\.io/dexadata/[a-z0-9/._-]+`' "$doc" | sed -E 's#.*ghcr\.io/dexadata/##; s#`$##')
		if [ -z "$missing" ]; then printf '  ok   %s\n' "PACKAGES covers published-images.md"
		else printf '  FAIL %s\n    missing from PACKAGES:%s\n' "PACKAGES covers published-images.md" "$missing"; fail=1; fi
	fi
	if [ "$fail" -eq 0 ]; then echo "release-check-public self-test: PASS"; return 0; fi
	echo "release-check-public self-test: FAIL"
	return 1
}

case "${1:-}" in
	--self-test) self_test ;;
	--packages) shift; [ $# -ge 1 ] && [ $# -le 2 ] || die "usage: release-check-public.sh --packages <tag> [<owner>]"; check_packages "$@" ;;
	*) [ $# -eq 2 ] || die "usage: release-check-public.sh <owner/name> <tag> | --packages <tag> [<owner>] | --self-test"; check "$1" "$2" ;;
esac
