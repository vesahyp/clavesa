#!/usr/bin/env bash
# gsc-client-to-ssm.sh: move the Desktop app OAuth client JSON that Google
# Cloud Console downloaded (client_secret_<id>.json) into an SSM Parameter
# Store SecureString, then delete the download. Nobody opens, copies or
# pastes the file, and nothing here prints the client secret.
#
# It takes only a file named client_secret_*.json in DOWNLOADS whose only
# top-level key is "installed" (a Desktop app client) and whose project_id
# starts with GSC_PROJECT_PREFIX (default "clavesa": the Google Cloud
# project made for this connector, not keitos' or any other). A Web
# application client ("web") or a client of another project is refused.
# Zero or more than one such file: it stops and lists the names, never
# the contents. It prints the project_id and client_id, never the secret.
#
# Env:
#   DOWNLOADS          where the browser saved it (default ~/Downloads)
#   GSC_CLIENT_PARAM   the SSM parameter (default /clavesa/google-search-console-client)
#   GSC_PROJECT_PREFIX the project_id must start with it (default clavesa)
#   AWS_PROFILE, AWS_REGION   as for any aws command
#   OVERWRITE=1        replace an existing parameter (a new client)
#
# From SSM to a connect: read it into a 0600 file (umask 077; never to the
# terminal), pass it to connect-google, then delete it:
#   tmp=$(umask 077; mktemp)
#   (umask 077; aws ssm get-parameter --name "$GSC_CLIENT_PARAM" --with-decryption \
#     --query Parameter.Value --output text > "$tmp")
#   clavesa credential connect-google gsc --store aws --client-file "$tmp"
#   rm -f "$tmp"
set -euo pipefail

downloads="${DOWNLOADS:-$HOME/Downloads}"
param="${GSC_CLIENT_PARAM:-/clavesa/google-search-console-client}"
prefix="${GSC_PROJECT_PREFIX:-clavesa}"

shopt -s nullglob
found=()
for f in "$downloads"/client_secret_*.json; do
  if ! jq -e '(keys == ["installed"]) and (.installed.client_id | type == "string") and (.installed.client_secret | type == "string")' "$f" >/dev/null 2>&1; then
    echo "gsc-client-to-ssm: skipped $(basename "$f"): not a Desktop app client (no single \"installed\" key)" >&2
    continue
  fi
  pid=$(jq -r '.installed.project_id // ""' "$f")
  if [[ "$pid" != "$prefix"* ]]; then
    echo "gsc-client-to-ssm: skipped $(basename "$f"): project ${pid:-unknown} is not the $prefix project (project_id must start with \"$prefix\")" >&2
    continue
  fi
  found+=("$f")
done
if [ "${#found[@]}" -eq 0 ]; then
  echo "gsc-client-to-ssm: no Desktop app client JSON (client_secret_*.json) in $downloads" >&2
  exit 1
fi
if [ "${#found[@]}" -gt 1 ]; then
  echo "gsc-client-to-ssm: more than one Desktop app client JSON in $downloads; keep only the new one:" >&2
  for f in "${found[@]}"; do echo "  $(basename "$f")" >&2; done
  exit 1
fi

file="${found[0]}"
client_id=$(jq -r ".installed.client_id" "$file")
project_id=$(jq -r ".installed.project_id" "$file")

overwrite=()
[ "${OVERWRITE:-}" = "1" ] && overwrite=(--overwrite)
aws ssm put-parameter --name "$param" --type SecureString \
  --description "Google OAuth Desktop app client for the clavesa Search Console connector" \
  --value "file://$file" ${overwrite[@]+"${overwrite[@]}"} >/dev/null

# Read it back and compare without printing: the stored client ID must
# match, and the stored document must equal the file.
stored_ok=$(aws ssm get-parameter --name "$param" --with-decryption \
  --query Parameter.Value --output text | jq -S . | cmp -s - <(jq -S . "$file") && echo yes || echo no)
if [ "$stored_ok" != "yes" ]; then
  echo "gsc-client-to-ssm: the parameter $param does not match the file; the file is kept" >&2
  exit 1
fi

rm -f -- "$file"
echo "Stored the Desktop app client $client_id of project $project_id in SSM $param (SecureString) and deleted $(basename "$file")."
