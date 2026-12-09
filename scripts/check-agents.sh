#!/usr/bin/env bash
# Checks that splitting AGENTS.md into per-directory files lost no rule.
#
#   scripts/check-agents.sh [BASE]
#
# BASE (default below) is the commit whose AGENTS.md files are the reference.
# Every sentence of every AGENTS.md at BASE must still appear, word for word
# (whitespace aside), in one of today's AGENTS.md files; so must every
# backticked name (tests, variables, functions) it mentions. Every crate a
# per-directory AGENTS.md names must have an AGENTS.md of its own, and the
# root AGENTS.md must list every per-directory file.
#
# After deliberately changing or dropping a rule, commit it and move BASE to
# that commit (say why in the commit message). Never move BASE to make a lost
# rule pass.
set -euo pipefail

BASE="${1:-89f3a8a}"
cd "$(git rev-parse --show-toplevel)"

fail=0
err() { echo "check-agents: $*" >&2; fail=1; }

# AGENTS.md files today and at BASE.
mapfile -t now_files < <(git ls-files --cached --others --exclude-standard -- 'AGENTS.md' '*/AGENTS.md' | sort)
mapfile -t base_files < <(git ls-tree -r --name-only "$BASE" | grep -E '(^|/)AGENTS\.md$' | sort)

# One line of text, whitespace collapsed.
norm() { perl -0777 -pe 's/\s+/ /g; s/^ //; s/ $//'; }

now_text=$(for f in "${now_files[@]}"; do [[ -f $f ]] && cat "$f"; echo; done | norm)
base_text=$(for f in "${base_files[@]}"; do git show "$BASE:$f"; echo; done | norm)

# Bullets of BASE, one per line ("- " markers dropped).
base_bullets() {
  printf '%s\n' "$base_text" | perl -pe 's/ - (?=\S)/\n/g' | perl -ne 's/^# AGENTS\.md //; print'
}

# Bullets that were split into several files on purpose; their sentences are
# still checked one by one (step 1).
SPLIT_BULLETS=(
  "Temporal server tests need"  # the schedule sentence went to crates/parton-temporal
)

# Where each moved bullet must be (file, then the start of the bullet). A
# bullet that constrains several crates is listed once per crate.
PLACEMENT=(
  "crates/parton-spicedb/AGENTS.md|The SpiceDB client (\`AuthzOptions\`)"
  "crates/parton-axum/AGENTS.md|\`parton-axum\` and \`parton-temporal\` must stop taking work"
  "crates/parton-temporal/AGENTS.md|\`parton-axum\` and \`parton-temporal\` must stop taking work"
  "crates/parton-axum/AGENTS.md|\`parton-axum\` serves through its own accept loop"
  "crates/parton-temporal/AGENTS.md|Temporal workers are \`!Send\`"
  "crates/parton-temporal/AGENTS.md|A schedule turned off is returned disabled"
  "crates/parton-axum/AGENTS.md|Redis session tests need"
  "crates/parton-axum-oauth/AGENTS.md|Redis session tests need"
  "crates/parton-axum-oauth/AGENTS.md|Browser login keeps its state"
  "crates/parton-auth-local/AGENTS.md|Browser login keeps its state"
  "crates/parton-temporalize/AGENTS.md|\`parton-temporalize\` never trusts a context"
  "crates/parton-authz/AGENTS.md|A deployment's authorization is one YAML file"
  "crates/parton-data/AGENTS.md|\`classMethods.User.getCurrentUser\` is in every role's schema"
  "crates/parton-graphql/AGENTS.md|\`classMethods.User.getCurrentUser\` is in every role's schema"
  "crates/parton-gqlize/AGENTS.md|\`GqlizeSlice\` takes a \`POST\` only"
  "crates/parton-axum-oauth/AGENTS.md|\`parton-axum-oauth\` never accepts"
  "crates/parton-auth-local/AGENTS.md|\`parton-auth-local\` (local login;"
  "crates/parton-email/AGENTS.md|\`parton-email\` renders MJML first"
  "crates/parton-email/AGENTS.md|Fakes for outside services"
  "crates/parton-files/AGENTS.md|Fakes for outside services"
  "packages/ui/AGENTS.md|\`packages/ui\` is the client side of the wire"
  "crates/parton-gqljdt/AGENTS.md|\`packages/ui\` is the client side of the wire"
  "crates/parton-items/AGENTS.md|\`packages/ui\` is the client side of the wire"
  "crates/parton-cli/AGENTS.md|\`parton-cli\`'s \`slices\` / \`events\` introspection"
)

# 0. Every bullet at BASE survives whole, unless it was split on purpose.
while IFS= read -r bl; do
  [[ -z $bl ]] && continue
  for sp in "${SPLIT_BULLETS[@]}"; do [[ $bl == "$sp"* ]] && continue 2; done
  [[ $now_text == *"$bl"* ]] || err "bullet missing or changed: ${bl:0:100}..."
done < <(base_bullets)

# 1. Every sentence at BASE survives (split at a full stop or closing paren
#    followed by a space and a capital or a backtick).
while IFS= read -r s; do
  [[ -z $s ]] && continue
  if [[ $now_text != *"$s"* ]]; then
    err "sentence missing: $s"
  fi
done < <(printf '%s\n' "$base_text" \
  | perl -pe 's/ - (?=\S)/\n/g; s/(?<=[.)]) (?=[A-Z`])/\n/g' \
  | perl -ne 's/^- //; s/^# AGENTS\.md$//; print')

# 2. Every backticked name at BASE survives.
while IFS= read -r tok; do
  if [[ $now_text != *"$tok"* ]]; then
    err "name missing: $tok"
  fi
done < <(printf '%s\n' "$base_text" | grep -oE '`[^`]+`' | sort -u)

# 2b. Each moved bullet is in every file it belongs to.
for entry in "${PLACEMENT[@]}"; do
  f=${entry%%|*}; start=${entry#*|}
  if [[ ! -f $f ]]; then err "$f is missing"; continue; fi
  [[ "$(norm < "$f")" == *"- $start"* ]] || err "$f lacks the bullet starting: $start"
done

# 3. Every crate a per-directory AGENTS.md names has its own AGENTS.md, and
#    the root lists every per-directory file.
for f in "${now_files[@]}"; do
  [[ $f == AGENTS.md ]] && continue
  dir=${f%/AGENTS.md}
  if [[ ! -f $f ]]; then err "$f is tracked but missing"; continue; fi
  if ! grep -qF "\`$f\`" AGENTS.md; then
    err "root AGENTS.md does not list $f"
  fi
  while IFS= read -r crate; do
    if [[ -d crates/$crate && ! -f crates/$crate/AGENTS.md ]]; then
      err "$f names $crate, but crates/$crate/AGENTS.md is missing"
    fi
  done < <(grep -oE '\bparton-[a-z-]*[a-z]' "$f" | sort -u)
  [[ -d $dir ]] || err "$f is not in an existing directory"
done

if (( fail )); then
  echo "check-agents: FAILED (reference: AGENTS.md files at $BASE)" >&2
  exit 1
fi
echo "check-agents: ok (${#now_files[@]} AGENTS.md files; every rule at $BASE is present)"
