#!/usr/bin/env bash
# Compose the GitHub Release body for a tag, from CHANGELOG.md.
#
# WHY THIS EXISTS. The release body used to be GoReleaser's commit list, and on
# a GA that list is empty by construction: a GA is cut from the rc, so the only
# commit between the two tags is the promotion itself. v0.4.7's release page
# says exactly one line, `release: promote v0.4.7 GA`, while CHANGELOG.md holds
# 35 entries for the same version. The page most people land on carried none of
# the release, and the prose written for humans stayed in a file.
#
# It also silently kept noise it meant to drop: the exclude filters were
# `^docs:`, `^test:`, `^chore:`, and every commit in this repository is scoped
# (`docs(changelog):`), so the anchored patterns never matched one of them.
# Removing the generated list removes that whole class rather than patching the
# regexes.
#
# The commits are not lost: the footer links the compare view, which is the
# complete log, one click away, instead of a filtered copy of it.
#
# Usage:
#   scripts/release-notes.sh v0.4.8           # GA: the [0.4.8] section
#   scripts/release-notes.sh v0.4.8-rc.1      # rc: the [Unreleased] section
#   scripts/release-notes.sh --ships-row v0.6.4    # the release's row of website/data/releases.yaml
#   scripts/release-notes.sh --add-ships-row v0.6.4 # write it there (the GA prepare)
#   scripts/release-notes.sh --self-test
#
# SHIPS WITH (#2836, ADR 0121 decision 2). The UI bundle and the runtime are
# pinned independently, so every body says which ones the release carries,
# read from the pins of the checked out commit: AIRFLOW_UI_VERSION in the
# Makefile, AIRFLOW_TASK_SDK_VERSION (and AIRFLOW_VERSION, once the runtime
# declares one) in runtime/Dockerfile, and the Python lines release.yaml
# builds. A GA also needs its row in website/data/releases.yaml, the table
# the compatibility page renders; a GA body without it fails, so a release
# never ships without its row.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CHANGELOG="${LEOFLOW_CHANGELOG:-$ROOT/CHANGELOG.md}"
REPO_URL="https://github.com/dexadata/dexaflow"
UPGRADES_URL="https://dexaflow.dexadata.ai/operate/upgrades/version-notes/"
BACKUP_URL="https://dexaflow.dexadata.ai/operate/backup-restore/"
REGRESSIONS_URL="$REPO_URL/issues?q=is%3Aissue+is%3Aopen+label%3Aregression"
RELEASES_DATA="website/data/releases.yaml"

# section <changelog-file> <heading>: print the body under `## <heading>`, up to
# the next `## ` heading. A pure filter, so the self-test needs no git and no
# release.
section() { # <file> <heading>
	awk -v want="$2" '
		$0 == "## " want { inside = 1; next }
		inside && /^## / { exit }
		inside           { print }
	' "$1"
}

# trim_blank_edges: drop leading and trailing blank lines, keeping the inner
# ones. Entries here run to several paragraphs and those blanks are the
# paragraphs.
trim_blank_edges() {
	awk '
		{ lines[NR] = $0 }
		END {
			s = 1; e = NR
			while (s <= e && lines[s] ~ /^[ \t]*$/) s++
			while (e >= s && lines[e] ~ /^[ \t]*$/) e--
			for (i = s; i <= e; i++) print lines[i]
		}
	'
}

# notes_body <changelog> <tag>: the human-written part of the release body.
#
# A GA has its own dated section, because cut-release.sh renames [Unreleased]
# to [X.Y.Z] in the prepare PR. An rc does not: it keeps [Unreleased], so that
# is where its entries are. Falling back rather than failing is what makes the
# same script right for both.
notes_body() { # <changelog> <tag>
	local file="$1" tag="$2" ver body
	ver="${tag#v}"
	body="$(section "$file" "[$ver]" | trim_blank_edges)"
	if [ -z "$body" ]; then
		# A dated heading carries the date: `## [0.4.8] - 2026-09-21`.
		body="$(awk -v pfx="## [$ver] " '
			index($0, pfx) == 1 { inside = 1; next }
			inside && /^## /    { exit }
			inside              { print }
		' "$file" | trim_blank_edges)"
	fi
	[ -n "$body" ] || body="$(section "$file" "[Unreleased]" | trim_blank_edges)"
	printf '%s\n' "$body"
}

# kind_block <body> <kind>: the entries under `### <kind>` in a section body,
# up to the next `### ` heading, edges trimmed. Empty when the kind is absent.
kind_block() { # <body> <kind>
	printf '%s\n' "$1" | awk -v want="### $2" '
		$0 == want   { inside = 1; next }
		inside && /^### / { exit }
		inside       { print }
	' | trim_blank_edges
}

# without_kinds <body> <kind>...: the section body with those `### <kind>`
# blocks removed, so an entry is printed once, in the opening.
without_kinds() { # <body> <kind>...
	local body="$1"; shift
	printf '%s\n' "$body" | awk -v drop="$(IFS=,; echo "$*")" '
		BEGIN { n = split(drop, d, ","); for (i = 1; i <= n; i++) skip["### " d[i]] = 1 }
		/^### / { dropping = ($0 in skip) }
		!dropping { print }
	' | trim_blank_edges
}

# opening <body>: what an operator reads before upgrading (#1557), in front of
# the per kind lists. Highlights when the release has them; Breaking changes
# and Action required always, with "None." when there is no entry, so that a
# release without them says so instead of leaving the reader to search.
#
# Then the two sections of #2671: how to roll the upgrade back (Rollback) and
# the regressions known in it (Known issues). Their inputs are arguments, not
# lookups, so the self-test drives them without git or GitHub.
opening() { # <body> [<rollback class>] [<known issues>]
	local hl br up
	hl="$(kind_block "$1" Highlights)"
	br="$(kind_block "$1" Breaking)"
	up="$(kind_block "$1" Upgrade)"
	if [ -n "$hl" ]; then printf '### Highlights\n\n%s\n\n' "$hl"; fi
	printf '### Breaking changes\n\n%s\n\n' "${br:-None.}"
	printf '### Action required\n\n%s\n\n' "${up:-None.}"
	if [ -n "${2:-}" ]; then printf '### Rollback\n\n%s\n\n' "$(rollback_text "$2")"; fi
	if [ -n "${3:-}" ]; then printf '### Known issues\n\n%s\n\n' "$3"; fi
	printf 'Read the [upgrades guide](%s) for the version you upgrade to before you upgrade.\n' "$UPGRADES_URL"
}

# ── Rollback class (#2671) ─────────────────────────────────────────────────
#
# Three classes, from the least to the most severe. A release gets the most
# severe of its changes, and when the script cannot tell, it says restore:
# telling an operator a downgrade is a binary swap when it is not costs them
# their data, telling them to restore a backup they did not need costs time.
#
#   binary   no new migration: rolling back is installing the previous version.
#   schema   every new migration's down loses nothing: run the down migrations
#            to the previous schema, then roll the binary back.
#   restore  a migration the previous version cannot run on, or a down that
#            loses data: restore the pre-upgrade backup.
#
# A migration says which it is in its down file, with a line
# `-- rollback: lossless` (schema) or `-- rollback: restore`; a down file
# without one counts as restore. An Upgrade changelog entry says it in a line
# `Rollback: binary swap`, `Rollback: schema step` or `Rollback: restore`; an
# Upgrade entry without one counts as restore, as the script cannot tell.

# class_rank <class>: 0 binary, 1 schema, 2 restore.
class_rank() { case "$1" in binary) echo 0 ;; schema) echo 1 ;; *) echo 2 ;; esac; }

# worse <a> <b>: the more severe of two classes.
worse() { if [ "$(class_rank "$1")" -ge "$(class_rank "$2")" ]; then echo "$1"; else echo "$2"; fi; }

# down_class: the class one down migration declares, read from stdin.
down_class() {
	local marker
	marker="$(grep -iE '^[[:space:]]*--[[:space:]]*rollback:' | head -1 | sed -E 's/^[^:]*:[[:space:]]*//' | tr '[:upper:]' '[:lower:]' | tr -d '[:space:].' || true)"
	case "$marker" in
		lossless) echo schema ;;
		*) echo restore ;;
	esac
}

# entry_class <entry>: the class one Upgrade entry declares, restore when it
# declares none. Case, spacing, a hyphen and a full stop do not matter.
entry_class() { # <entry>
	local norm
	norm="$(printf '%s' "$1" | tr '[:upper:]' '[:lower:]' | tr -s ' \t-' '   ')"
	case "$norm" in
		*"rollback: restore"*) echo restore ;;
		*"rollback: schema step"*) echo schema ;;
		*"rollback: binary swap"*) echo binary ;;
		*) echo restore ;;
	esac
}

# upgrade_class <upgrade block>: the most severe class of the Upgrade entries,
# binary when there are none. An entry starts at a line `- `; the lines under
# it are its paragraphs.
upgrade_class() { # <upgrade entries>
	local cls=binary entry="" line
	while IFS= read -r line; do
		if [[ "$line" == "- "* ]]; then
			[ -z "$entry" ] || cls="$(worse "$cls" "$(entry_class "$entry")")"
			entry="$line"
		elif [ -n "$entry" ]; then
			entry="$entry $line"
		fi
	done <<<"$1"
	[ -z "$entry" ] || cls="$(worse "$cls" "$(entry_class "$entry")")"
	echo "$cls"
}

# rollback_text <class>: the paragraph the release body carries.
rollback_text() { # <class>
	case "$1" in
		binary) printf '**Binary swap.** This release adds no migration: rolling back is installing the previous version (`helm rollback`, or the previous Lite binary).' ;;
		schema) printf '**Schema step.** This release can be undone without losing data the previous version had: run the down migrations back to the previous release'"'"'s schema, and any step the Action required entries name, then `helm rollback` (Lite restores its pre-upgrade snapshot instead). The [version notes](%s) list the migrations of each version.' "$UPGRADES_URL" ;;
		*) printf '**Restore.** This release carries a change the previous version cannot run on, or whose undo loses data: rolling back is restoring the backup taken before the upgrade ([backup and restore](%s)). Take one before you upgrade.' "$BACKUP_URL" ;;
	esac
}

# previous_ga <tag>: the newest GA tag before this one. A rollback goes back to
# the GA an operator ran, never to an rc, so an rc's class counts every
# migration since that GA too.
previous_ga() { # <tag>
	git -C "$ROOT" describe --tags --abbrev=0 --match 'v[0-9]*' --exclude '*-*' "${1}^" 2>/dev/null || true
}

# release_class <tag> <body>: the class of this release, from the migrations
# added since the previous GA and the Upgrade entries. Restore when the
# previous GA or the tag cannot be read (a shallow checkout), since nothing
# then says the release is milder.
release_class() { # <tag> <body>
	local tag="$1" ref="$1" prev cls f added
	cls="$(upgrade_class "$(kind_block "$2" Upgrade)")"
	if ! git -C "$ROOT" rev-parse -q --verify "${tag}^{commit}" >/dev/null 2>&1; then
		# A rehearsal before the tag (RELEASING.md): classify what HEAD holds.
		if git -C "$ROOT" rev-parse -q --verify "HEAD^{commit}" >/dev/null 2>&1; then
			echo "release-notes: no tag ${tag} yet; the rollback class is computed from HEAD" >&2
			ref=HEAD
		else
			echo "::warning::release-notes: cannot read ${tag} or HEAD; the rollback class says Restore" >&2
			echo restore; return
		fi
	fi
	prev="$(previous_ga "$ref")"
	if [ -z "$prev" ]; then
		echo "::warning::release-notes: no GA tag before ${tag} in this checkout (shallow?); the rollback class says Restore" >&2
		echo restore; return
	fi
	added="$(git -C "$ROOT" diff --no-renames --name-only --diff-filter=A "$prev" "$ref" -- 'migrations/*.down.sql')" || { echo restore; return; }
	if [ -z "$added" ]; then echo "$cls"; return; fi
	cls="$(worse "$cls" schema)"
	while IFS= read -r f; do
		[ -n "$f" ] || continue
		cls="$(worse "$cls" "$(git -C "$ROOT" show "${ref}:${f}" | down_class)")"
	done <<<"$added"
	echo "$cls"
}

# ── Known issues (#2671) ───────────────────────────────────────────────────
#
# The open issues labeled `regression`: behavior that worked in an earlier GA
# and broke. RELEASE_NOTES_REGRESSIONS (one "number<TAB>title" per line, or
# "none") stands in for the lookup, for the self-test and for a rehearsal.

# known_issues_text <tsv> <ok>: the section body; ok is 0 when the lookup
# worked. A failed lookup links the search, never says "None known.".
known_issues_text() { # <tsv> <ok>
	if [ "$2" != 0 ]; then
		printf 'The list could not be read when this release was built: see the [open regression issues](%s).' "$REGRESSIONS_URL"
		return
	fi
	if [ -z "$1" ]; then printf 'None known.'; return; fi
	local n t
	while IFS=$'\t' read -r n t; do
		[ -n "$n" ] || continue
		printf -- '- %s ([#%s](%s/issues/%s))\n' "$(md_escape "$t")" "$n" "$REPO_URL" "$n"
	done <<<"$1"
}

# md_escape <text>: an issue title as plain text in the release body. Markdown
# and HTML characters are escaped, and @ becomes an entity so a title never
# mentions anyone from the release page.
md_escape() { # <text>
	printf '%s' "$1" | sed -e 's/[][\\`*_{}<>#|!~]/\\&/g' -e 's/@/\&#64;/g'
}

# regression_issues: "number<TAB>title" for each open regression issue.
regression_issues() {
	if [ -n "${RELEASE_NOTES_REGRESSIONS:-}" ]; then
		[ "$RELEASE_NOTES_REGRESSIONS" = none ] || printf '%s\n' "$RELEASE_NOTES_REGRESSIONS"
		return 0
	fi
	command -v gh >/dev/null 2>&1 || return 1
	gh api -X GET --paginate "repos/dexadata/dexaflow/issues" -f state=open -f labels=regression -f per_page=100 \
		--jq '.[] | select(.pull_request | not) | "\(.number)\t\(.title)"' 2>/dev/null
}

# previous_tag <tag>: the tag before this one, for the compare link. Silent when
# there is none (the first release) rather than printing a broken link.
previous_tag() { # <tag>
	git -C "$ROOT" describe --tags --abbrev=0 "${1}^" 2>/dev/null || true
}


# ── Ships with (#2836) ─────────────────────────────────────────────────────

# pin_ui <root>: AIRFLOW_UI_VERSION of the Makefile.
pin_ui() { sed -n 's/^AIRFLOW_UI_VERSION[[:space:]]*?=[[:space:]]*//p' "$1/Makefile" | head -1; }

# pin_sdk <root>: the Task SDK the runtime image installs.
pin_sdk() { sed -n 's/^ARG AIRFLOW_TASK_SDK_VERSION=//p' "$1/runtime/Dockerfile" | head -1; }

# pin_core <root>: the Airflow line the Task SDK pairs with. The runtime's
# AIRFLOW_VERSION when it declares one (#2833); otherwise the Task SDK's own
# numbering, where 1.M.P pairs with Airflow 3.M.P by convention (patch
# numbers have not always matched; #2833 makes the runtime declare it).
pin_core() {
	local core sdk
	core="$(sed -n 's/^ARG AIRFLOW_VERSION=//p' "$1/runtime/Dockerfile" | head -1)"
	if [ -n "$core" ]; then printf '%s\n' "$core"; return; fi
	sdk="$(pin_sdk "$1")"
	case "$sdk" in 1.*.*) printf '3.%s\n' "${sdk#1.}" ;; esac
}

# python_lines <root>: the Python lines of the runtime images, the first
# python matrix of release.yaml, space separated.
python_lines() {
	sed -n 's/^[[:space:]]*python:[[:space:]]*\[\(.*\)\][[:space:]]*$/\1/p' "$1/.github/workflows/release.yaml" | head -1 | tr -d '" ' | tr ',' ' '
}

# data_lines <root>: the Python lines of the data variant release.yaml
# publishes, space separated.
data_lines() {
	sed -n 's/^[[:space:]]*name: Publish dexaflow-runtime data (py\([0-9.]*\)).*/\1/p' "$1/.github/workflows/release.yaml" | sort -u -t. -k1,1n -k2,2n | tr '\n' ' ' | sed 's/ $//'
}

# and_list <word>...: "a", "a and b", "a, b and c".
and_list() {
	case $# in
		0) ;;
		1) printf '%s' "$1" ;;
		*) local last="${!#}"; printf '%s and %s' "$(IFS=,; a=("${@:1:$#-1}"); printf '%s' "${a[*]}" | sed 's/,/, /g')" "$last" ;;
	esac
}

# ships_with <root>: the "Ships with" block of the body. Dies when a pin
# cannot be read, since a body that names nothing is the gap this closes.
ships_with() {
	local ui sdk core py data
	ui="$(pin_ui "$1")"; sdk="$(pin_sdk "$1")"; core="$(pin_core "$1")"
	py="$(python_lines "$1")"; data="$(data_lines "$1")"
	if [ -z "$ui" ] || [ -z "$sdk" ] || [ -z "$core" ] || [ -z "$py" ]; then
		echo "FATAL: could not read what the release ships with (UI bundle '$ui', Task SDK '$sdk', Airflow core '$core', Python '$py')" >&2
		return 1
	fi
	# shellcheck disable=SC2086 # the lines are words on purpose
	printf '### Ships with\n\n'
	printf -- '- Airflow UI bundle [%s](https://airflow.apache.org/docs/apache-airflow/%s/release_notes.html)\n' "$ui" "$ui"
	printf -- '- Airflow Task SDK [%s](https://pypi.org/project/apache-airflow-task-sdk/%s/), for Airflow core [%s](https://airflow.apache.org/docs/apache-airflow/%s/release_notes.html)\n' "$sdk" "$sdk" "$core" "$core"
	# shellcheck disable=SC2086
	printf -- '- Runtime images for Python %s' "$(and_list $py)"
	# shellcheck disable=SC2086
	if [ -n "$data" ]; then printf '; the data variant for Python %s' "$(and_list $data)"; fi
	printf '\n'
}

# ships_row <root> <tag>: the release's entry of website/data/releases.yaml.
ships_row() {
	local ui sdk core py data
	ui="$(pin_ui "$1")"; sdk="$(pin_sdk "$1")"; core="$(pin_core "$1")"
	py="$(python_lines "$1")"; data="$(data_lines "$1")"
	[ -n "$ui" ] && [ -n "$sdk" ] && [ -n "$core" ] && [ -n "$py" ] || { ships_with "$1" >/dev/null; return 1; }
	printf -- '- release: "%s"\n  ui_bundle: "%s"\n  task_sdk: "%s"\n  airflow_core: "%s"\n  python: "%s"\n  data_python: "%s"\n' \
		"${2#v}" "$ui" "$sdk" "$core" "$(echo $py | tr ' ' ',')" "$(echo $data | tr ' ' ',')"
}

# has_ships_row <file> <tag>: whether the data file has the tag's row.
has_ships_row() { grep -qxF -- "- release: \"${2#v}\"" "$1" 2>/dev/null; }

# put_ships_row <file> <version> <row>: writes <row> as the version's entry
# of the data file's releases, newest first: in place of the version's row
# when there is one, otherwise above the first older release. The row goes
# through the environment, since the awk of macOS refuses a newline in -v.
put_ships_row() {
	local file="$1" ver="${2#v}" tmp
	[ -f "$file" ] || { echo "FATAL: $file is missing" >&2; return 1; }
	tmp="$(mktemp)"
	SHIPS_ROW="$3" SHIPS_VER="$ver" awk '
		function older(a, b,   x, y, i) {
			split(a, x, "."); split(b, y, ".")
			for (i = 1; i <= 3; i++) if (x[i] + 0 != y[i] + 0) return x[i] + 0 < y[i] + 0
			return 0
		}
		BEGIN { row = ENVIRON["SHIPS_ROW"]; want = ENVIRON["SHIPS_VER"] }
		/^releases:/ { inlist = 1; print; next }
		inlist && /^- release: "/ {
			v = $0; sub(/^- release: "/, "", v); sub(/".*$/, "", v)
			skip = 0
			if (v == want) { if (!done) print row; done = 1; skip = 1; next }
			if (!done && older(v, want)) { print row; done = 1 }
			print; next
		}
		skip && /^  / { next }
		{ skip = 0 }
		inlist && !/^[ -]/ && NF { if (!done) print row; done = 1; inlist = 0 }
		{ print }
		END {
			if (inlist && !done) { print row; done = 1 }
			if (!done) exit 1
		}
	' "$file" >"$tmp" || { rm -f "$tmp"; echo "FATAL: $file has no releases: list" >&2; return 1; }
	mv "$tmp" "$file"
}

# add_ships_row <root> <tag>: writes the tag's row, read from the tree's
# pins, into the tree's data file.
add_ships_row() {
	local row
	row="$(ships_row "$1" "$2")" || return 1
	put_ships_row "$1/$RELEASES_DATA" "$2" "$row"
}

# ships_row_of <file> <tag>: the tag's row as the data file has it, empty
# when it has none.
ships_row_of() {
	awk -v want="- release: \"${2#v}\"" '
		$0 == want { on = 1; print; next }
		on && /^  / { print; next }
		{ on = 0 }
	' "$1" 2>/dev/null
}

self_test() {
	local fail=0
	_eq() { if [ "$1" = "$2" ]; then printf '  ok   %s\n' "$3"
		else printf '  FAIL %s\n    got:  %q\n    want: %q\n' "$3" "$1" "$2"; fail=1; fi; }
	local tmp; tmp="$(mktemp -d)"; trap 'rm -rf "${tmp:-}"' RETURN
	printf '%s\n' '# Changelog' '' '## [Unreleased]' '' '### Added' '' '- pending thing' '' \
		'## [0.4.8] - 2026-09-21' '' '### Fixed' '' '- the ga thing' '' '  second paragraph' '' \
		'## [0.4.7] - 2026-09-19' '' '### Fixed' '' '- the old thing' > "$tmp/cl.md"

	# A GA takes its own dated section, never [Unreleased] and never the one below.
	local ga; ga="$(notes_body "$tmp/cl.md" v0.4.8)"
	_eq "$(printf '%s' "$ga" | grep -c 'the ga thing')"   "1" "GA takes its dated section"
	_eq "$(printf '%s' "$ga" | grep -c 'pending thing')"  "0" "GA does not take [Unreleased]"
	_eq "$(printf '%s' "$ga" | grep -c 'the old thing')"  "0" "GA stops at the previous version"
	_eq "$(printf '%s' "$ga" | grep -c 'second paragraph')" "1" "a multi-paragraph entry survives"

	# An rc has no section of its own, so it reports what is pending.
	local rc; rc="$(notes_body "$tmp/cl.md" v0.4.9-rc.1)"
	_eq "$(printf '%s' "$rc" | grep -c 'pending thing')"  "1" "an rc falls back to [Unreleased]"
	_eq "$(printf '%s' "$rc" | grep -c 'the ga thing')"   "0" "an rc does not take a released section"

	# The whole point of the change: a body that is not empty. An empty one is
	# what shipped before, and it looked like a successful release.
	_eq "$([ -n "$ga" ] && echo nonempty)" "nonempty" "the GA body is not empty"

	# Edges trimmed, paragraphs kept.
	_eq "$(printf '%s' "$ga" | head -1)" "### Fixed" "no leading blank line"
	_eq "$(printf '%s' "$ga" | tail -1 | tr -d ' ')" "secondparagraph" "no trailing blank line"

	# The opening (#1557): the three kinds an operator reads first.
	local b2 op rest
	b2="$(printf '%s\n' '### Highlights' '' '- why this release' '' '### Upgrade' '' '- run the migration' '' '### Fixed' '' '- a fix')"
	op="$(opening "$b2")"
	_eq "$(printf '%s' "$op" | grep -c '^### ')" "3" "the opening has Highlights, Breaking changes and Action required"
	_eq "$(printf '%s' "$op" | grep -A2 '^### Breaking changes' | tail -1)" "None." "no Breaking entry says None."
	_eq "$(printf '%s' "$op" | grep -A2 '^### Action required' | tail -1)" "- run the migration" "Upgrade entries are the Action required section"
	_eq "$(printf '%s' "$op" | grep -c 'a fix')" "0" "the opening carries no other kind"
	rest="$(without_kinds "$b2" Highlights Breaking Upgrade)"
	_eq "$(printf '%s' "$rest" | grep -cE 'why this release|run the migration')" "0" "an opening entry is not printed twice"
	_eq "$(printf '%s' "$rest" | head -1)" "### Fixed" "the other kinds follow, edges trimmed"
	op="$(opening "$ga")"
	_eq "$(printf '%s' "$op" | grep -c '^### Highlights')" "0" "no Highlights heading when none were written"
	_eq "$(printf '%s' "$op" | grep -c '^None\.$')" "2" "a release with no Breaking or Upgrade entry says None. twice"

	# Rollback class (#2671): what each down file and Upgrade entry declares.
	_eq "$(printf '%s\n' '-- 070_x.down.sql' '-- rollback: lossless' 'DROP TABLE x;' | down_class)" "schema" "a lossless down is a schema step"
	_eq "$(printf '%s\n' '-- Rollback: Lossless.' | down_class)" "schema" "the marker ignores case and a full stop"
	_eq "$(printf '%s\n' '-- rollback: restore' | down_class)" "restore" "a down marked restore is a restore"
	_eq "$(printf '%s\n' 'DROP TABLE x;' | down_class)" "restore" "a down without a marker counts as restore"
	_eq "$(upgrade_class '')" "binary" "no Upgrade entry raises nothing"
	_eq "$(upgrade_class '- set the new key')" "restore" "an Upgrade entry without a Rollback line counts as restore"
	_eq "$(upgrade_class '- set the new key. Rollback: binary swap.')" "binary" "an Upgrade entry can declare a binary swap"
	_eq "$(upgrade_class "$(printf '%s\n' '- a' '' '  Rollback:  Schema-Step.')")" "schema" "a Rollback line in a later paragraph, any spacing or hyphen"
	_eq "$(upgrade_class "$(printf '%s\n' '- a Rollback: binary swap' '- b Rollback: schema step')")" "schema" "the most severe entry wins"
	_eq "$(upgrade_class "$(printf '%s\n' '- a Rollback: binary swap' '- b')")" "restore" "one undeclared entry among declared ones counts as restore"

	# The class of a tagged release, on a fixture repository. A git hook exports
	# the repository variables, which would point these commands at ours.
	(
		unset GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE GIT_OBJECT_DIRECTORY GIT_ALTERNATE_OBJECT_DIRECTORIES GIT_COMMON_DIR GIT_PREFIX
		ROOT="$tmp/repo"
		mkdir -p "$ROOT/migrations"
		g() { git -C "$ROOT" -c core.hooksPath=/dev/null -c user.name=t -c user.email=t@t -c commit.gpgsign=false -c tag.gpgsign=false "$@" >/dev/null; }
		g init -q
		echo a > "$ROOT/migrations/001_a.down.sql"; g add -A; g commit -qm one; g tag v1.0.0
		echo doc > "$ROOT/README"; g add -A; g commit -qm two; g tag v1.0.1
		printf '%s\n' '-- rollback: lossless' > "$ROOT/migrations/002_b.down.sql"; g add -A; g commit -qm three; g tag v1.1.0-rc.1
		printf '%s\n' 'DROP TABLE c;' > "$ROOT/migrations/003_c.down.sql"; g add -A; g commit -qm four; g tag v1.1.0
		_eq "$(release_class v1.0.1 "")" "binary" "no new migration since the previous GA is a binary swap"
		_eq "$(release_class v1.0.1 "$(printf '%s\n' '### Upgrade' '' '- x Rollback: restore')")" "restore" "an Upgrade entry raises a binary release"
		_eq "$(release_class v1.0.1 "$(printf '%s\n' '### Upgrade' '' '- x Rollback: binary swap')")" "binary" "a declared binary Upgrade entry keeps a binary release"
		_eq "$(release_class v1.1.0-rc.1 "")" "schema" "an rc whose new migrations are lossless is a schema step"
		_eq "$(release_class v1.1.0 "")" "restore" "a GA counts every migration since the previous GA, unmarked ones as restore"
		_eq "$(release_class v1.0.0 "" 2>/dev/null)" "restore" "no previous GA to compare with says restore"
		_eq "$(release_class v1.0.0 "" 2>&1 >/dev/null | grep -c '::warning::')" "1" "the restore fallback warns"
		# A rehearsal before the tag classifies HEAD: v1.1.0 is HEAD here, and
		# against v1.0.1 it holds an unmarked down.
		_eq "$(release_class v1.2.0 "" 2>/dev/null)" "restore" "a rehearsal before the tag classifies HEAD"
		# Renumbering: 003 deleted and 004 added with the same body is a
		# rename to git, and the added file must still count.
		mv "$ROOT/migrations/003_c.down.sql" "$ROOT/migrations/004_c.down.sql"
		g add -A; g commit -qm five; g tag v1.1.1
		_eq "$(release_class v1.1.1 "")" "restore" "a new file git would see as a rename still counts"
		[ "$fail" -eq 0 ]
	) || fail=1
	_eq "$(rollback_text binary | grep -c '^\*\*Binary swap')" "1" "the binary class names itself"
	_eq "$(rollback_text schema | grep -c 'down migrations')" "1" "the schema step says to run the downs"
	_eq "$(rollback_text other | grep -c 'backup-restore')" "1" "restore links the backup guide"

	# Known issues (#2671).
	_eq "$(known_issues_text "" 0)" "None known." "no open regression says None known."
	_eq "$(known_issues_text "$(printf '12\tsomething broke\n13\tanother')" 0 | grep -c '^- ')" "2" "each open regression is listed"
	_eq "$(known_issues_text "$(printf '12\tsomething broke')" 0)" "- something broke ([#12]($REPO_URL/issues/12))" "an entry links its issue"
	_eq "$(known_issues_text "$(printf '12\tping @someone in <b>*bold*</b>')" 0)" "- ping &#64;someone in \\<b\\>\\*bold\\*\\</b\\> ([#12]($REPO_URL/issues/12))" "a title mentions no one and renders as text"
	_eq "$(known_issues_text "" 1 | grep -c 'label%3Aregression')" "1" "a failed lookup links the search instead of saying None known."
	_eq "$(RELEASE_NOTES_REGRESSIONS=none regression_issues; echo "rc=$?")" "rc=0" "the override none is an empty list"
	_eq "$(RELEASE_NOTES_REGRESSIONS=$'7\tx' regression_issues)" $'7\tx' "the override stands in for the lookup"
	op="$(opening "$ga" schema "None known.")"
	_eq "$(printf '%s' "$op" | grep -cE '^### (Rollback|Known issues)$')" "2" "the opening carries Rollback and Known issues"
	_eq "$(printf '%s' "$op" | grep -A2 '^### Known issues' | tail -1)" "None known." "Known issues reads None known."
	_eq "$(printf '%s' "$op" | grep -n '^### ' | tail -1 | cut -d: -f2)" "### Known issues" "Known issues closes the opening"


	# Ships with (#2836): read from the pins of a fixture tree.
	local sw="$tmp/ships"
	mkdir -p "$sw/runtime" "$sw/.github/workflows" "$sw/website/data"
	printf '%s\n' 'AIRFLOW_UI_VERSION ?= 3.3.2' > "$sw/Makefile"
	printf '%s\n' 'ARG PYTHON_VERSION=3.11' 'ARG AIRFLOW_TASK_SDK_VERSION=1.3.1' > "$sw/runtime/Dockerfile"
	printf '%s\n' 'jobs:' '  runtime:' '    strategy:' '      matrix:' '        python: ["3.11", "3.12", "3.13"]' \
		'  data:' '    name: Publish dexaflow-runtime data (py3.11)' '  data12:' '    name: Publish dexaflow-runtime data (py3.12)' > "$sw/.github/workflows/release.yaml"
	local ships; ships="$(ships_with "$sw")"
	_eq "$(printf '%s' "$ships" | head -1)" "### Ships with" "the block has its heading"
	_eq "$(printf '%s' "$ships" | grep -c 'UI bundle \[3.3.2\](https://airflow.apache.org/docs/apache-airflow/3.3.2/release_notes.html)')" "1" "the UI bundle links its Airflow release notes"
	_eq "$(printf '%s' "$ships" | grep -c 'Task SDK \[1.3.1\](https://pypi.org/project/apache-airflow-task-sdk/1.3.1/), for Airflow core \[3.3.1\]')" "1" "the Task SDK links PyPI and names the Airflow core it follows"
	_eq "$(printf '%s' "$ships" | grep -c 'Python 3.11, 3.12 and 3.13; the data variant for Python 3.11 and 3.12')" "1" "the Python lines of the images and of the data variant"
	printf '%s\n' 'ARG AIRFLOW_VERSION=3.3.4' 'ARG AIRFLOW_TASK_SDK_VERSION=1.3.4' > "$sw/runtime/Dockerfile"
	_eq "$(pin_core "$sw")" "3.3.4" "a declared AIRFLOW_VERSION is the Airflow core"
	printf '%s\n' 'ARG AIRFLOW_TASK_SDK_VERSION=1.3.1' > "$sw/runtime/Dockerfile"
	: > "$sw/Makefile"
	_eq "$(ships_with "$sw" 2>/dev/null; echo "rc=$?")" "rc=1" "a pin that cannot be read fails instead of naming nothing"
	printf '%s\n' 'AIRFLOW_UI_VERSION ?= 3.3.2' > "$sw/Makefile"
	printf '%s\n' '# rows' 'releases:' '- release: "0.6.4"' '  ui_bundle: "old"' '- release: "0.6.3"' '  ui_bundle: "3.3.2"' > "$sw/website/data/releases.yaml"
	add_ships_row "$sw" v0.6.5
	_eq "$(sed -n 3p "$sw/website/data/releases.yaml")" '- release: "0.6.5"' "a new row goes first"
	_eq "$(grep -c '^- release:' "$sw/website/data/releases.yaml")" "3" "the older rows stay"
	add_ships_row "$sw" v0.6.4
	_eq "$(grep -c 'release: "0.6.4"' "$sw/website/data/releases.yaml")" "1" "writing a row again replaces it"
	_eq "$(grep -c 'ui_bundle: "old"' "$sw/website/data/releases.yaml")" "0" "the replaced row's fields are gone"
	_eq "$(grep -A5 'release: "0.6.4"' "$sw/website/data/releases.yaml" | grep -c 'python: "3.11,3.12,3.13"')" "1" "the row lists the Python lines"
	_eq "$(grep '^- release:' "$sw/website/data/releases.yaml" | tr -d '\n')" '- release: "0.6.5"- release: "0.6.4"- release: "0.6.3"' "a rewritten row keeps its place"
	put_ships_row "$sw/website/data/releases.yaml" v0.6.10 $'- release: "0.6.10"\n  ui_bundle: "x"'
	put_ships_row "$sw/website/data/releases.yaml" v0.5.9 $'- release: "0.5.9"\n  ui_bundle: "y"'
	_eq "$(grep '^- release:' "$sw/website/data/releases.yaml" | tr -d '\n')" '- release: "0.6.10"- release: "0.6.5"- release: "0.6.4"- release: "0.6.3"- release: "0.5.9"' "a row goes in version order, 0.6.10 above 0.6.5"
	_eq "$(ships_row_of "$sw/website/data/releases.yaml" v0.5.9)" $'- release: "0.5.9"\n  ui_bundle: "y"' "a row is read back whole"
	printf '%s\n' 'releases:' > "$tmp/empty.yaml"
	put_ships_row "$tmp/empty.yaml" v0.6.4 '- release: "0.6.4"'
	_eq "$(cat "$tmp/empty.yaml")" $'releases:\n- release: "0.6.4"' "the first row of an empty list"
	_eq "$(has_ships_row "$sw/website/data/releases.yaml" v0.6.5 && echo yes)" "yes" "the row is found by its tag"
	_eq "$(has_ships_row "$sw/website/data/releases.yaml" v0.6.6 || echo no)" "no" "a release without a row has none"

	if [ "$fail" -eq 0 ]; then echo "self-test: PASS"; return 0; else echo "self-test: FAIL"; return 1; fi
}

[ "${1:-}" = "--self-test" ] && { self_test; exit $?; }
case "${1:-}" in
	--ships-row) ships_row "$ROOT" "${2:?usage: --ships-row <tag>}"; exit $? ;;
	--add-ships-row) add_ships_row "$ROOT" "${2:?usage: --add-ships-row <tag>}"; exit $? ;;
	# --put-ships-row <file> <tag>: the row on stdin (changelog-sync.sh).
	--put-ships-row) put_ships_row "${2:?usage: --put-ships-row <file> <tag>}" "${3:?usage: --put-ships-row <file> <tag>}" "$(cat)"; exit $? ;;
	--ships-row-of) ships_row_of "${2:?usage: --ships-row-of <file> <tag>}" "${3:?usage: --ships-row-of <file> <tag>}"; exit $? ;;
esac

tag="${1:-}"
[ -n "$tag" ] || { echo "usage: $(basename "$0") <tag> | --ships-row <tag> | --add-ships-row <tag> | --self-test" >&2; exit 2; }
[ -f "$CHANGELOG" ] || { echo "FATAL: $CHANGELOG not found" >&2; exit 1; }

# A GA keeps its row in the table the compatibility page renders: the
# prepare commit writes it (cut-release.sh), so a GA without one was cut by
# hand and its page would miss the release. Checked before anything is
# printed, so a refusal leaves no partial notes behind.
case "$tag" in
	*-*) ;;
	*) has_ships_row "$ROOT/$RELEASES_DATA" "$tag" || { echo "FATAL: $RELEASES_DATA has no row for $tag: run scripts/release-notes.sh --add-ships-row $tag and commit it" >&2; exit 1; } ;;
esac
ships="$(ships_with "$ROOT")" || exit 1

body="$(notes_body "$CHANGELOG" "$tag")"
if [ -z "$body" ]; then
	# Loud, not empty. A release page with no notes is the defect this script
	# exists to remove, and it is indistinguishable from a successful one.
	echo "FATAL: no changelog section for ${tag} and no [Unreleased] to fall back to" >&2
	exit 1
fi

cat <<HEADER
## Dexaflow ${tag}

A \`0.x\` (pre-1.0) build — SemVer carries the maturity, there is no separate
alpha/beta, and the pre-alpha series ended at \`v0.0.1\` (ADR 0037). APIs and
on-disk shape may still evolve between minor versions; \`-rc.N\` tags are release
candidates gated by the E2E suite. Install **this exact release** with:

\`\`\`bash
curl -fsSL https://raw.githubusercontent.com/dexadata/dexaflow/${tag}/install.sh | LEOFLOW_VERSION=${tag} sh
\`\`\`

> A bare \`curl … | sh\` installs the latest **stable** release (\`/releases/latest\`
> excludes pre-releases), so on a pre-release page it would NOT give you \`${tag}\`.
> \`LEOFLOW_VERSION\` must sit on the **\`sh\`** side of the pipe (not \`curl\`) — a
> \`VAR=x curl … | sh\` prefix sets the var for \`curl\` only, so \`install.sh\` would
> not see it and would fall back to latest-stable.

---

HEADER

cls="$(release_class "$tag" "$body")"
if issues="$(regression_issues)"; then known="$(known_issues_text "$issues" 0)"
else known="$(known_issues_text "" 1)"; fi
opening "$body" "$cls" "$known"
printf '\n'
printf '%s\n\nEvery release'"'"'s line is in the [compatibility table](https://dexaflow.dexadata.ai/reference/compatibility/#what-each-release-ships).\n' "$ships"
printf '\n---\n\n'
rest="$(without_kinds "$body" Highlights Breaking Upgrade)"
[ -z "$rest" ] || printf '%s\n\n' "$rest"

prev="$(previous_tag "$tag")"
echo '---'
if [ -n "$prev" ]; then
	printf '**Full commit log:** %s/compare/%s...%s\n\n' "$REPO_URL" "$prev" "$tag"
fi
cat <<'FOOTER'
Artifacts are checksummed (SHA-256) and the checksums file is cosign-signed
(keyless). Verify with `cosign verify-blob`.
FOOTER
