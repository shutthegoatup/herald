#!/usr/bin/env bash
# Usage: notes.sh [commit] [module directory]
# Prints the top of a module's release notes for a commit on main: the breaking changes
# (type!:) merged since its last release and touching it, each with the "BREAKING CHANGE:"
# paragraph of its pull request's description, and, for the root module, whether the schema
# changed; then every pull request merged since that release that touched it. GitHub's
# generated notes would list the other module's pull requests too. Reading descriptions needs
# gh and GH_TOKEN; without them breaking changes are listed by title only.
set -euo pipefail

target=${1:-HEAD}
module=${2:-}
source "$(dirname "$0")/module.sh"
last=$(git tag --merged "$target" | grep -E "$semver" | sort -V | tail -n 1 || true)
range=$target
if [ -n "$last" ]; then
  range=$last..$target
fi

# The paragraph that starts with "BREAKING CHANGE:", without the marker.
breaking_paragraph() {
  tr -d '\r' | awk '
    /^BREAKING[ -]CHANGE:/ { on = 1; sub(/^BREAKING[ -]CHANGE:[ \t]*/, "") }
    on && /^[ \t]*$/ { exit }
    on { print }
  '
}

breaking= changes=
while IFS= read -r -d '' commit; do
  commit=${commit#$'\n'}
  subject=${commit%%$'\n'*}
  body=${commit#*$'\n'}
  title=$subject number=
  if [[ $subject =~ ^Merge\ pull\ request\ \#([0-9]+) ]]; then
    number=${BASH_REMATCH[1]}
    title=${body%%$'\n'*}
  elif [[ $subject =~ \ \(\#([0-9]+)\)$ ]]; then
    number=${BASH_REMATCH[1]}
    title=${subject% (#*}
  fi
  changes+="- ${title}${number:+ (#$number)}"$'\n'
  if [[ ! $title =~ ^[a-z]+(\([^\)]*\))?!: ]]; then
    continue
  fi
  detail=$(breaking_paragraph <<<"$body")
  if [ -z "$detail" ] && [ -n "$number" ] && [ -n "${GH_TOKEN:-}" ]; then
    detail=$(gh pr view "$number" --json body --jq .body | breaking_paragraph)
  fi
  breaking+="- ${title}${number:+ (#$number)}"$'\n'
  if [ -n "$detail" ]; then
    breaking+=$(sed 's/^/  /' <<<"$detail")$'\n'
  fi
done < <(git log --first-parent --reverse --format='%s%n%b%x00' "$range" -- "${paths[@]}")

schema=
# The migrations were once in migrations/: a file only moved from there changes nothing.
if [ -z "$module" ] && [ -n "$last" ] && [ -n "$(git diff --name-only -M100% --diff-filter=r "$last" "$target" -- migrations/ internal/store/migrations/)" ]; then
  schema='This release changes the schema: run `Migrate`, or apply `Migrations` with your own tooling.'
fi

if [ -n "$breaking" ]; then
  printf '## Breaking changes\n\n%s\n' "$breaking"
fi
if [ -n "$schema" ]; then
  printf '## Schema\n\n%s\n\n' "$schema"
fi
if [ -n "$changes" ]; then
  printf "## What's changed\n\n%s" "$changes"
fi
