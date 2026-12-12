#!/bin/bash
# Install an immutable snapshot so edits to the checkout cannot break ongoing collection.
set -euo pipefail
umask 077
cd "$(dirname "$0")/.."
base="$HOME/.local/share/agent-telemetry"
current="$base/current"
cli="$HOME/.local/bin/agent-telemetry"
extension="$HOME/.omp/agent/extensions/agent-telemetry.ts"
label=local.agent-telemetry
domain="gui/$(id -u)"
plist="$HOME/Library/LaunchAgents/$label.plist"
wrapper="export { default } from '$current/adapters/omp/index.mjs';"

[[ $(uname -s) == Darwin ]] || { echo 'macOS is required for launchd' >&2; exit 1; }
if [[ -f "$extension" && $(<"$extension") != "$wrapper" ]]; then echo "Unmanaged OMP extension at $extension" >&2; exit 1; fi
if [[ ( -e "$cli" || -L "$cli" ) && $(readlink "$cli" || true) != "$current/agent-telemetry" ]]; then echo "Unmanaged executable at $cli" >&2; exit 1; fi
if [[ -f "$plist" && $(plutil -extract ProgramArguments.0 raw -o - "$plist") != "$current/agent-telemetry" ]]; then echo "Unmanaged service at $plist" >&2; exit 1; fi
if [[ -e "$current" && ! -L "$current" ]]; then echo "Unmanaged directory at $current" >&2; exit 1; fi
if [[ ${1:-} == disable && $# == 1 ]]; then
    if launchctl print "$domain/$label" >/dev/null 2>&1; then launchctl bootout "$domain/$label"; fi
    if [[ -f "$extension" ]]; then rm "$extension"; fi
    if [[ -f "$plist" ]]; then rm "$plist"; fi
    echo 'Collection disabled. Local journal, binaries and replay CLI retained.'
    exit 0
fi
[[ $# == 0 ]] || { echo 'usage: install-macos.sh [disable]' >&2; exit 2; }
node -e 'if (+process.versions.node.split(".")[0] < 22) throw Error("Node 22+ required")'
[[ -x bin/agent-telemetry ]] || { echo 'Run make build first' >&2; exit 1; }
mkdir -p "$base/releases" "$(dirname "$plist")" "$(dirname "$cli")" "$(dirname "$extension")"
release=$(mktemp -d "$base/releases/build.XXXXXXXX")
mkdir -p "$release"/{adapters/{omp,streams},sdk/typescript,spec}
install -m 700 bin/agent-telemetry "$release/agent-telemetry"
cp adapters/receipt.mjs "$release/adapters/"
cp adapters/omp/{index,feedback}.mjs "$release/adapters/omp/"
cp adapters/streams/index.mjs "$release/adapters/streams/"
cp sdk/typescript/{index,registry,traceparent}.mjs "$release/sdk/typescript/"
cp spec/streams.json "$release/spec/"
file="$release/$label.plist"
plutil -create xml1 "$file"
plutil -insert Label -string "$label" "$file"
args=$(node -p 'JSON.stringify(process.argv.slice(1))' -- "$current/agent-telemetry" serve --watch --streams "$current/adapters/streams/index.mjs")
plutil -insert ProgramArguments -json "$args" "$file"
plutil -insert EnvironmentVariables -dictionary "$file"
plutil -insert EnvironmentVariables.PATH -string "$(dirname "$(command -v node)"):$HOME/.local/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin" "$file"
if [[ -n ${PI_JEV_BENCH_LOG:-} ]]; then plutil -insert EnvironmentVariables.PI_JEV_BENCH_LOG -string "$PI_JEV_BENCH_LOG" "$file"; fi
plutil -insert RunAtLoad -bool YES "$file"
plutil -insert KeepAlive -bool YES "$file"
plutil -insert ThrottleInterval -integer 10 "$file"
plutil -insert StandardErrorPath -string "$base/collector.log" "$file"
plutil -lint "$file"
previous=$(readlink "$current" || true)
active=false
if launchctl print "$domain/$label" >/dev/null 2>&1; then
    [[ -n "$previous" && -f "$plist" ]] || { echo 'Refusing to replace unmanaged service' >&2; exit 1; }
    active=true
elif /usr/sbin/lsof -nP -iTCP:17321 -sTCP:LISTEN >/dev/null; then
    echo 'Loopback port 17321 is busy' >&2
    exit 1
fi
select_release() {
    ln -s "$1" "$base/activate.$$"
    mv -fh "$base/activate.$$" "$current"
    cp "$1/$label.plist" "$plist.new"
    mv -f "$plist.new" "$plist"
}
# Keep the service registered for binary upgrades. On plist changes, wait for
# launchd to finish removing the old label before bootstrapping its replacement.
restart=false
unload_service() {
    launchctl bootout "$domain/$label"
    local attempt
    for ((attempt=0; attempt<100; attempt++)); do
        if ! launchctl print "$domain/$label" >/dev/null 2>&1; then return 0; fi
        sleep 0.1
    done
    echo "Timed out unloading $label" >&2
    return 1
}
start_service() {
    if $restart; then launchctl kickstart -k "$domain/$label"
    else launchctl bootstrap "$domain" "$plist"; fi
}
rollback() {
    trap - ERR
    if ! $restart && launchctl print "$domain/$label" >/dev/null 2>&1; then unload_service; fi
    if [[ -n "$previous" ]]; then
        select_release "$previous"
        if $active; then start_service; fi
    else
        rm -f "$current" "$plist"
    fi
    echo 'Could not activate collector, see collector.log' >&2
    exit 1
}
if $active; then
    if cmp -s "$file" "$plist"; then restart=true; else unload_service; fi
fi
trap rollback ERR
select_release "$release"
start_service
/usr/bin/curl --fail --silent --noproxy '*' --connect-timeout 1 --max-time 3 --retry 4 --retry-delay 1 --retry-connrefused --output /dev/null http://127.0.0.1:17321/health
if [[ ! -L "$cli" ]]; then ln -s "$current/agent-telemetry" "$cli"; fi
printf '%s\n' "$wrapper" > "$extension.new"
mv -f "$extension.new" "$extension"
trap - ERR
printf 'Activated %s\n' "$release"
