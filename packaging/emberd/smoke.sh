#!/usr/bin/env bash
# Run only inside a fresh, offline container as a non-root user with a
# disposable, writable home. See docs/headless.md. Never print bearer URLs.
set -euo pipefail
export LC_ALL=C
umask 077
[[ $(id -u) != 0 && -w "$HOME" && ! -e "$HOME/emberstream" ]]
cd "$HOME"
tar -xzf /bundle.tar.gz
cd emberstream
./emberstream init https://link.example.invalid 14712 14711
state="$HOME/.local/share/emberstream"
config="$HOME/.config/emberstream/emberd.toml"
mkdir -p "$HOME/Videos"
cp /pattern.mp4 "$HOME/Videos/EmberPattern.2020.mp4"
sed -i -e "s|^# shared = .*|shared = [\"$HOME/Videos\"]|" \
  -e 's/search_seconds = 8/search_seconds = 1/' "$config"
./start.sh
trap './stop.sh' EXIT
./status.sh
[[ -s $state/emberd-setup-code && $(stat -c %a "$state/emberstream.key") = 600 ]]
url=$(./emberstream manifest)
path=$(printf '%s' "$url" | cut -d/ -f4)
[[ "$url" == "https://link.example.invalid/$path/manifest.json" && $path =~ ^[0-9a-f]{64}$ ]]
if ./emberstream rotate >/dev/null 2>&1; then exit 1; fi

request() {
  local port=$1 code=$2 route=$3 method=$4
  exec 3<>/dev/tcp/127.0.0.1/"$port"
  printf '%s %s HTTP/1.1\r\nHost: 127.0.0.1:%s\r\nConnection: close\r\n' "$method" "$route" "$port" >&3
  if [[ $# -ge 5 ]]; then printf 'Range: %s\r\n' "$5" >&3; fi
  printf '\r\n' >&3
  cat <&3 > "$HOME/reply"
  exec 3>&-
  local protocol actual reason
  read -r protocol actual reason < "$HOME/reply"
  echo "$method on $port returned $actual"
  [[ $actual == "$code" ]]
  sed '1,/^\r$/d' "$HOME/reply" > "$HOME/body"
}

request 14711 200 /api/health GET
request 14711 401 /api/emberstream GET
request 14711 200 / GET
grep -qi '<!doctype html' "$HOME/body"
request 14712 404 /api/health GET
request 14712 404 /invalid/manifest.json GET
request 14712 200 "/$path/manifest.json" GET
grep -Fq '"id":"io.github.nicpaesk.emberstream"' "$HOME/body"
request 14712 200 "/$path/catalog/movie/ember/search=EmberPattern.json" GET
id=$(grep -Eo 'es_[a-f0-9]{32}_[0-9]+' "$HOME/body" | head -n 1)
request 14712 200 "/$path/stream/movie/$id.json" GET
play=$(grep -Eo '/play/[a-f0-9]{64}' "$HOME/body" | head -n 1)
request 14712 206 "$play" HEAD bytes=-512
[[ ! -s "$HOME/body" ]]
request 14712 206 "$play" GET bytes=-512
tail -c 512 /pattern.mp4 | cmp - "$HOME/body"
request 14712 200 "$play" GET
cmp /pattern.mp4 "$HOME/body"
if grep -Fq -e "$path" -e "$play" -f "$state/emberd-setup-code" "$state/console.log"; then exit 1; fi
./stop.sh
if ./status.sh; then exit 1; fi
new=$(./emberstream rotate)
[[ "$new" != "$url" ]]
./start.sh
request 14712 404 "/$path/manifest.json" GET
request 14712 404 "$play" GET
request 14712 200 "/$(printf '%s' "$new" | cut -d/ -f4)/manifest.json" GET
./stop.sh
trap - EXIT
echo 'Isolated archive smoke test passed'
