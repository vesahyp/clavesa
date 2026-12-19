#!/usr/bin/env bash
# gsc-oauth-check.sh: ask Google whether the OAuth client in
# CLAVESA_GOOGLE_CLIENT_ID accepts the redirect address of the Search
# Console connect (docs/ideas/search-console.md):
#   http://127.0.0.1:53682/callback    CLI and local UI
#
# The client must be a Desktop app client. Google accepts a loopback
# redirect for a Desktop app client without registration, so for the
# right client this address passes with nothing set up; a Web application
# client refuses it unless it is registered.
#
# GSC_REDIRECTS (space-separated) adds more addresses to the check, such
# as the hosted UI's https://ui.clavesa.dev/connect/google/callback
# (ADR-044, which needs a Web application client of its own).
#
# It sends the consent request without following redirects. Google answers
# an accepted redirect with a 302 to its sign-in page, and a refused one
# (redirect_uri_mismatch) with a 302 to /signin/oauth/error. No login, no
# secret: the client ID is public.
#
# Exit 0 when every address is accepted, 1 when one is not, 2 on a usage
# error or an answer this script does not know.
set -euo pipefail

client_id="${CLAVESA_GOOGLE_CLIENT_ID:-}"
if [ -z "$client_id" ]; then
  echo "gsc-oauth-check: set CLAVESA_GOOGLE_CLIENT_ID to the OAuth client ID" >&2
  exit 2
fi

# auth_error prints the error name inside Google's authError parameter
# (base64url of a small protobuf whose first field is the name, such as
# redirect_uri_mismatch or invalid_client).
auth_error() {
  local enc pad
  enc=$(printf '%s' "$1" | sed -n 's/.*[?&]authError=\([^&]*\).*/\1/p' | tr '_-' '/+')
  pad=$(( (4 - ${#enc} % 4) % 4 ))
  enc="$enc$(printf '%*s' "$pad" '' | tr ' ' '=')"
  printf '%s' "$enc" | base64 --decode 2>/dev/null | LC_ALL=C tr -c 'a-z_' '\n' | grep -m1 -E '^[a-z]+(_[a-z]+)+$' || true
}

auth="https://accounts.google.com/o/oauth2/v2/auth"
scope="https://www.googleapis.com/auth/webmasters.readonly"
status=0

redirects="http://127.0.0.1:53682/callback ${GSC_REDIRECTS:-}"
for redirect in $redirects; do
  # -G + --data-urlencode builds the query string with correct encoding.
  headers=$(curl -sS -o /dev/null -D - --max-time 20 -G "$auth" \
    --data-urlencode "client_id=$client_id" \
    --data-urlencode "redirect_uri=$redirect" \
    --data-urlencode "response_type=code" \
    --data-urlencode "scope=$scope" \
    --data-urlencode "access_type=offline" \
    --data-urlencode "prompt=consent" \
    --data-urlencode "state=gsc-oauth-check")
  code=$(printf '%s\n' "$headers" | awk 'toupper($1) ~ /^HTTP\// {c=$2} END {print c}')
  location=$(printf '%s\n' "$headers" | awk 'tolower($1) == "location:" {print $2}' | tr -d '\r' | tail -n 1)
  case "$code" in
    301|302|303)
      if [[ "$location" == *"/signin/oauth/error"* ]]; then
        reason=$(auth_error "$location")
        if [ "$reason" = "redirect_uri_mismatch" ] || [ -z "$reason" ]; then
          echo "NOT accepted: $redirect (Google: ${reason:-an OAuth error}; is it a Desktop app client?)"
          status=1
        else
          echo "unknown:      $redirect (Google: $reason; is CLAVESA_GOOGLE_CLIENT_ID right?)" >&2
          [ "$status" -eq 0 ] && status=2
        fi
      else
        echo "accepted:     $redirect"
      fi
      ;;
    400)
      echo "NOT accepted: $redirect (Google answered 400; is the client ID right?)"
      status=1
      ;;
    *)
      echo "unknown:      $redirect (HTTP ${code:-none}, location ${location:-none})" >&2
      [ "$status" -eq 0 ] && status=2
      ;;
  esac
done
exit "$status"
