#!/usr/bin/env bash

set -euo pipefail

readonly EXCLUDED_ADMIN_EMAIL='training@avalanchio.com'

usage() {
  cat <<'USAGE'
Usage:
  delete_users.sh [--dry-run] [--yes] [--service-accounts | --only-service-accounts]
                  [--keep EMAIL|SERVICE_ACCOUNT_ID|SERVICE_ACCOUNT_NAME]...

Deletes all users of the Confluent Cloud organization except
training@avalanchio.com, which is never deleted. Use --keep (repeatable) to
spare other users (by email) or service accounts (by ID or name).

  --service-accounts        Delete all service accounts too.
  --only-service-accounts   Delete the service accounts and no users.

Deleting a service account removes its role bindings and the API keys that it
owns, so the applications that use those keys stop working. This includes the
shared account of the labs (lab4-shared); spare it with --keep if you need it.

Deleting a user also removes the role bindings of the user and the API keys
that the user owns. The user can be invited again (see invite_users.sh), but the
keys and the bindings are not restored.

  --dry-run   Only show which users would be deleted.
  --yes       Do not ask for confirmation.
  --keep      Email, ID or name of a user or service account that must not be
              deleted (case-insensitive).

Without --yes, the script lists what it deletes and asks you to type DELETE.

The Confluent CLI must be installed and logged in as an administrator. jq is
required. Pending invitations are not users and are not touched.
USAGE
}

confirm='true'
dry_run='false'
with_users='true'
with_sas='false'
declare -A keep=()
keep[${EXCLUDED_ADMIN_EMAIL,,}]=1
while [[ $# -gt 0 ]]; do
  case $1 in
    --yes) confirm='false'; shift ;;
    --dry-run) dry_run='true'; shift ;;
    --service-accounts) with_sas='true'; shift ;;
    --only-service-accounts) with_sas='true'; with_users='false'; shift ;;
    --keep) [[ $# -ge 2 ]] || { usage >&2; exit 2; }; keep[${2,,}]=1; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) usage >&2; exit 2 ;;
  esac
done

for tool in confluent jq; do
  command -v "$tool" >/dev/null 2>&1 || { echo "Error: $tool was not found in PATH." >&2; exit 1; }
done

# Targets: kind (user or service-account), id, label.
declare -a kinds=()
declare -a ids=()
declare -a labels=()

if [[ $with_users == 'true' ]]; then
  echo 'Fetching the current Confluent Cloud user list...'
  users_json=$(confluent iam user list -o json)
  if ! jq -e 'type == "array"' >/dev/null <<< "$users_json"; then
    echo 'Error: Confluent CLI returned an unexpected user-list format.' >&2
    exit 1
  fi
  while IFS=$'\t' read -r id label; do
    [[ -z $id || -z $label ]] && continue
    [[ -n ${keep[${label,,}]:-} || -n ${keep[${id,,}]:-} ]] && continue
    kinds+=(user); ids+=("$id"); labels+=("$label")
  done < <(jq -r '.[] | select((.id | type) == "string" and (.email | type) == "string") | [.id, .email] | @tsv' <<< "$users_json")
fi

if [[ $with_sas == 'true' ]]; then
  echo 'Fetching the current service account list...'
  sas_json=$(confluent iam service-account list -o json)
  if ! jq -e 'type == "array"' >/dev/null <<< "$sas_json"; then
    echo 'Error: Confluent CLI returned an unexpected service-account list format.' >&2
    exit 1
  fi
  while IFS=$'\t' read -r id label; do
    [[ -z $id || -z $label ]] && continue
    [[ -n ${keep[${label,,}]:-} || -n ${keep[${id,,}]:-} ]] && continue
    kinds+=(service-account); ids+=("$id"); labels+=("$label")
  done < <(jq -r '.[] | select((.id | type) == "string" and (.name | type) == "string") | [.id, .name] | @tsv' <<< "$sas_json")
fi

if [[ ${#ids[@]} -eq 0 ]]; then
  echo "Nothing to delete (kept: ${!keep[*]})."
  exit 0
fi

echo "Will delete ${#ids[@]} account(s). Kept: ${!keep[*]}"
for index in "${!ids[@]}"; do
  printf '  %-15s %s (%s)\n' "${kinds[$index]}" "${labels[$index]}" "${ids[$index]}"
done

if [[ $dry_run == 'true' ]]; then
  echo 'Dry run; nothing was deleted.'
  exit 0
fi

if [[ $confirm == 'true' ]]; then
  read -r -p 'Type DELETE to continue: ' confirmation
  if [[ $confirmation != 'DELETE' ]]; then
    echo 'Cancelled; nothing was deleted.'
    exit 0
  fi
fi

failed=0
for index in "${!ids[@]}"; do
  echo "Deleting ${kinds[$index]} ${labels[$index]} (${ids[$index]})..."
  if [[ ${kinds[$index]} == user ]]; then
    confluent iam user delete "${ids[$index]}" --force || { echo "  failed" >&2; failed=$((failed + 1)); }
  else
    confluent iam service-account delete "${ids[$index]}" --force || { echo "  failed" >&2; failed=$((failed + 1)); }
  fi
done

if [[ $failed -ne 0 ]]; then
  echo "Done with $failed failure(s)." >&2
  exit 1
fi
echo "Deleted ${#ids[@]} account(s)."
