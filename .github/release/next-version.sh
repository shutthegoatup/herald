#!/usr/bin/env bash
# Usage: next-version.sh [commit] [module directory]
# Prints the tag to release a module at a commit on main, such as v1.2.3 for the root module
# or <dir>/v1.2.3 for a module of its own, or nothing if a release of it already contains the commit or nothing
# it publishes changed since its last release.
# The bump is the largest that any pull request merged since the last release and touching
# the module asks for, by its Conventional Commits title: feat is a minor version, a breaking
# change (type!:) a minor one before v1,
# anything else a patch. From v1 a breaking change needs a new module path, so it is refused
# rather than tagged.
set -euo pipefail

target=${1:-HEAD}
module=${2:-}
source "$(dirname "$0")/module.sh"

# An older commit's run can finish after a newer one has released it.
if [ -n "$(git tag --contains "$target" | grep -E "$semver" || true)" ]; then
  exit 0
fi

last=$(git tag --merged "$target" | grep -E "$semver" | sort -V | tail -n 1 || true)
range=$target
if [ -n "$last" ]; then
  range=$last..$target
  if git diff --quiet "$last" "$target" -- "${paths[@]}"; then
    exit 0
  fi
fi
last=${last:-${prefix}v0.0.0}

bump=patch
while IFS= read -r -d '' commit; do
  commit=${commit#$'\n'}
  subject=${commit%%$'\n'*}
  body=${commit#*$'\n'}
  title=$subject
  # A merge commit's subject names the branch; GitHub puts the pull request's title below it.
  if [[ $subject == "Merge pull request #"* ]]; then
    title=${body%%$'\n'*}
  fi
  if [[ $title =~ ^[a-z]+(\([^\)]*\))?!: ]]; then
    bump=breaking
    break
  fi
  if [[ $title =~ ^feat(\([^\)]*\))?: ]]; then
    bump=minor
  fi
done < <(git log --first-parent --format='%s%n%b%x00' "$range" -- "${paths[@]}")

IFS=. read -r major minor patch <<<"${last#"${prefix}"v}"
case $bump in
  breaking)
    if [ "$major" -ge 1 ]; then
      echo "a breaking change after $last needs the module path to end in /v$((major + 1))" >&2
      exit 1
    fi
    minor=$((minor + 1)) patch=0
    ;;
  minor) minor=$((minor + 1)) patch=0 ;;
  patch) patch=$((patch + 1)) ;;
esac
echo "${prefix}v$major.$minor.$patch"
