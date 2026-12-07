#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

mode=${1:?arm64, publish or cleanup}
if [[ "$mode" != publish ]]; then
  : "${CI_JOB_ID:?}"
  image="pepeunit-server-arm64:$CI_JOB_ID"
  container="pepeunit-server-arm64-$CI_JOB_ID"
fi

cleanup() {
  local containers images
  containers=$(docker ps --all --quiet --filter "name=^/$container$") || return
  if [[ -n "$containers" ]]; then docker rm -fv "$container" || return; fi
  images=$(docker image ls --quiet --filter "reference=$image") || return
  if [[ -n "$images" ]]; then docker image rm "$image" || return; fi
}
if [[ "$mode" == cleanup ]]; then cleanup; exit; fi

: "${CI_API_V4_URL:?}" "${CI_PROJECT_ID:?}" "${CI_COMMIT_TAG:?}" "${CI_JOB_TOKEN:?}"
project="${CI_API_V4_URL%/}/projects/$CI_PROJECT_ID"
tag=$(jq -rn --arg value "$CI_COMMIT_TAG" '$value|@uri')
file="pepeunit-server-$CI_COMMIT_TAG-linux-arm64"
package="$project/packages/generic/pepeunit-server/$tag/pepeunit-server-$tag-linux-arm64"
release="$project/releases/$tag"
temporary=$(mktemp -d)

finish() {
  local status=$?
  rm -rf -- "$temporary"
  if [[ "$mode" == arm64 ]] && ! cleanup; then
    echo "ARM64 build cleanup failed." >&2
    if ((status == 0)); then status=1; fi
  fi
  exit "$status"
}
trap finish EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

request() {
  local method=$1 url=$2 status
  shift 2
  status=$(printf 'JOB-TOKEN: %s\n' "$CI_JOB_TOKEN" | curl --header @- \
    --silent --show-error --connect-timeout 30 --max-time 1800 \
    --request "$method" --output "$temporary/response" --write-out '%{http_code}' \
    "$@" "$url") || return 1
  case "$status" in
    2??) return 0 ;;
    302|303|307|308)
      # A package download may redirect to its object storage URL.
      if [[ "$method" == GET && "$url" == "$package" ]]; then return 0; fi
      ;;
    404) return 3 ;;
  esac
  echo "GitLab request failed: $method $url (HTTP $status)" >&2
  return 1
}

case "$mode" in
  arm64)
    if request GET "$package"; then
      echo "Keeping published file: $file"
      exit 0
    else
      status=$?
      if ((status != 3)); then exit "$status"; fi
    fi
    DOCKER_BUILDKIT=0 docker build --platform linux/amd64 --force-rm --pull \
      -f docker/arm64.Dockerfile -t "$image" .
    docker create --name "$container" "$image" /pepeunit
    docker cp "$container:/pepeunit" "$temporary/$file"
    test -s "$temporary/$file"
    request PUT "$package" --upload-file "$temporary/$file"
    ;;
  publish)
    : "${HUB_IMAGE:?}"
    request GET "$package"
    link=$(jq -n --arg name "$file" --arg url "$package" \
      '{name: $name, url: $url, link_type: "package"}')
    if request GET "$release"; then
      existing=$(jq -c --arg name "$file" '.assets.links[] | select(.name == $name)' "$temporary/response")
      if [[ -z "$existing" ]]; then
        request POST "$release/assets/links" --json "$link"
      elif ! jq -e --arg url "$package" '.url == $url and .link_type == "package"' <<< "$existing" >/dev/null; then
        id=$(jq -r '.id' <<< "$existing")
        request PUT "$release/assets/links/$id" --json "$link"
      fi
    else
      status=$?
      if ((status != 3)); then exit "$status"; fi
      description="The [Docker Hub image](https://hub.docker.com/r/$HUB_IMAGE/tags) targets Linux AMD64. The Linux ARM64 binary requires glibc and OpenSSL 3."
      payload=$(jq -n --arg tag "$CI_COMMIT_TAG" --arg description "$description" --argjson link "$link" \
        '{name: ("Release Tag - " + $tag), tag_name: $tag, description: $description, assets: {links: [$link]}}')
      request POST "$project/releases" --json "$payload"
    fi
    ;;
  *) echo "Unknown release mode: $mode" >&2; exit 2 ;;
esac
