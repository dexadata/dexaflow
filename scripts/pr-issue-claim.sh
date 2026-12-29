#!/usr/bin/env bash
# Check that a pull request from outside the project works on an issue its
# author claimed first (CONTRIBUTING.md, "Discuss first").
#
# A contributor comments on an issue to take it and a maintainer assigns it to
# them; the pull request then names that issue. This keeps two people from
# fixing the same thing in parallel (it happened on #2910, #2912 and #2914:
# an outside pull request and ours, minutes apart), and it is how the
# maintainer tells a person who wants to help from an account that opens pull
# requests on every new issue it sees.
#
# Exempt: members, owners and collaborators of the repository, bots, and a
# pull request whose description carries a line `Trivial: <reason>` and that
# changes only documentation (*.md, website/content/).
#
# Usage:
#   scripts/pr-issue-claim.sh <repo> <pr-number>   # reads the API with gh
#   scripts/pr-issue-claim.sh --decide             # reads KEY=VALUE lines on stdin
#   scripts/pr-issue-claim.sh --self-test
set -euo pipefail

# decide: reads AUTHOR, ASSOCIATION, BODY_TRIVIAL (yes|no), DOCS_ONLY (yes|no),
# ISSUE (number or empty), ISSUE_STATE, ISSUE_ASSIGNEES (space separated) from
# the environment and prints "pass: <why>" or "fail: <why>".
decide() {
	case "${ASSOCIATION:-NONE}" in
	OWNER | MEMBER | COLLABORATOR) echo "pass: $AUTHOR is a $ASSOCIATION of the repository"; return ;;
	esac
	case "$AUTHOR" in
	*"[bot]") echo "pass: $AUTHOR is a bot"; return ;;
	esac
	if [ "${BODY_TRIVIAL:-no}" = yes ]; then
		if [ "${DOCS_ONLY:-no}" = yes ]; then
			echo "pass: trivial documentation change"
		else
			echo "fail: a Trivial: line is only for pull requests that change documentation alone"
		fi
		return
	fi
	if [ -z "${ISSUE:-}" ]; then
		echo "fail: name the issue this pull request works on (for example 'Fixes #123'); open one first if there is none"
		return
	fi
	if [ "${ISSUE_STATE:-}" != open ]; then
		echo "fail: issue #$ISSUE is ${ISSUE_STATE:-missing}; name an open issue"
		return
	fi
	local a
	for a in ${ISSUE_ASSIGNEES:-}; do
		if [ "$a" = "$AUTHOR" ]; then
			echo "pass: issue #$ISSUE is assigned to $AUTHOR"
			return
		fi
	done
	if [ -n "${ISSUE_ASSIGNEES:-}" ]; then
		echo "fail: issue #$ISSUE is assigned to someone else ($ISSUE_ASSIGNEES); comment on it before starting"
	else
		echo "fail: issue #$ISSUE is not assigned to you yet; comment on it to take it, and a maintainer assigns it"
	fi
}

self_test() {
	local fails=0
	t() { # <want> KEY=VALUE...
		local want="$1" got
		shift
		got=$(env -i "$@" bash -c "$(declare -f decide); decide")
		case "$got" in
		"$want"*) ;;
		*) echo "FAIL: $* -> $got (want $want)"; fails=$((fails + 1)) ;;
		esac
	}
	t pass AUTHOR=neochaotic ASSOCIATION=OWNER
	t pass AUTHOR=x ASSOCIATION=COLLABORATOR
	t pass "AUTHOR=dependabot[bot]" ASSOCIATION=NONE
	t fail AUTHOR=x ASSOCIATION=FIRST_TIME_CONTRIBUTOR
	t fail AUTHOR=x ASSOCIATION=NONE ISSUE=5 ISSUE_STATE=closed
	t fail AUTHOR=x ASSOCIATION=NONE ISSUE=5 ISSUE_STATE=open
	t fail AUTHOR=x ASSOCIATION=NONE ISSUE=5 ISSUE_STATE=open ISSUE_ASSIGNEES=neochaotic
	t pass AUTHOR=x ASSOCIATION=CONTRIBUTOR ISSUE=5 ISSUE_STATE=open "ISSUE_ASSIGNEES=neochaotic x"
	t pass AUTHOR=x ASSOCIATION=NONE BODY_TRIVIAL=yes DOCS_ONLY=yes
	t fail AUTHOR=x ASSOCIATION=NONE BODY_TRIVIAL=yes DOCS_ONLY=no
	[ "$fails" -eq 0 ] && echo "pr-issue-claim self-test: OK"
	return "$fails"
}

retry() {
	local i
	for i in 1 2 3 4; do
		if "$@"; then return 0; fi
		[ "$i" = 4 ] && return 1
		sleep $((i * 10))
	done
}

from_api() { # <repo> <pr>
	local repo="$1" pr="$2" info body files
	info=$(retry gh api "repos/$repo/pulls/$pr" -q '[.user.login, .author_association] | @tsv')
	IFS=$'\t' read -r AUTHOR ASSOCIATION <<<"$info"
	body=$(retry gh api "repos/$repo/pulls/$pr" -q '.body // ""')
	BODY_TRIVIAL=no
	if grep -qE '^Trivial: .+' <<<"$body"; then BODY_TRIVIAL=yes; fi
	files=$(retry gh api "repos/$repo/pulls/$pr/files?per_page=100" -q '.[].filename')
	DOCS_ONLY=yes
	while IFS= read -r f; do
		case "$f" in
		*.md | website/content/*) ;;
		*) DOCS_ONLY=no ;;
		esac
	done <<<"$files"
	ISSUE=$(printf '%s\n' "$body" | grep -oiE '(fix(es|ed)?|close[sd]?|resolve[sd]?|refs?|part of) #[0-9]+' | head -1 | grep -oE '[0-9]+' || true)
	ISSUE_STATE="" ISSUE_ASSIGNEES=""
	if [ -n "$ISSUE" ]; then
		if info=$(retry gh api "repos/$repo/issues/$ISSUE" -q '[(if .pull_request then "pull-request" else .state end), ([.assignees[].login] | join(" "))] | @tsv'); then
			IFS=$'\t' read -r ISSUE_STATE ISSUE_ASSIGNEES <<<"$info"
		else
			ISSUE_STATE=missing
		fi
	fi
	export AUTHOR ASSOCIATION BODY_TRIVIAL DOCS_ONLY ISSUE ISSUE_STATE ISSUE_ASSIGNEES
	decide
}

case "${1:-}" in
--self-test) self_test ;;
--decide)
	while IFS='=' read -r k v; do [ -n "$k" ] && export "$k=$v"; done
	decide
	;;
"") echo "usage: $0 <repo> <pr> | --decide | --self-test" >&2; exit 2 ;;
*)
	out=$(from_api "$1" "$2")
	echo "$out"
	case "$out" in pass:*) exit 0 ;; *) exit 1 ;; esac
	;;
esac
