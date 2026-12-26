# Sourced by the release scripts with $module, a module's directory ("" for the root
# module), and $target, a commit. Sets $prefix, the module's tag prefix; $semver, the pattern
# of its release tags; and $paths, the pathspecs of the files the module publishes.
prefix=${module:+$module/}
semver="^${prefix}v[0-9]+\.[0-9]+\.[0-9]+$"
if [ -n "$module" ]; then
  paths=("$module")
else
  # The root module leaves out .github and every directory that is a module of its own.
  paths=(. ':!.github')
  while IFS= read -r mod; do
    paths+=(":!$(dirname "$mod")")
  done < <(git ls-tree -r --name-only "$target" | grep '/go\.mod$' || true)
fi
