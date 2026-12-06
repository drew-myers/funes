bin_dir := env_var("HOME") / ".local/bin"
ext_dir := env_var("HOME") / ".pi/agent/extensions"
data_dir := env_var_or_default("FUNES_DATA_DIR", env_var("HOME") / ".local/share/funes")
plist_label := "com.funes.daemon"
plist_path := env_var("HOME") / "Library/LaunchAgents" / plist_label + ".plist"

default:
    @just --list

# Run fmt check, clippy, and tests
check:
    cargo fmt --check
    cargo clippy --all-targets -- -D warnings
    cargo test

# Run tests
test:
    cargo test

# Build release binary
build:
    cargo build --release

# Build and install funes binary to ~/.local/bin/funes
install-bin: build
    mkdir -p "{{bin_dir}}"
    install -m 755 target/release/funes "{{bin_dir}}/funes"

# Symlink pi extension into ~/.pi/agent/extensions/funes.ts
install-pi:
    mkdir -p "{{ext_dir}}"
    ln -sfn "{{justfile_directory()}}/pi-extension/funes.ts" "{{ext_dir}}/funes.ts"

# Install and start the macOS launchd user daemon
install-daemon: install-bin
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p "{{data_dir}}" "$(dirname "{{plist_path}}")"
    cat > "{{plist_path}}" <<EOF
    <?xml version="1.0" encoding="UTF-8"?>
    <!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
    <plist version="1.0">
    <dict>
        <key>Label</key>
        <string>{{plist_label}}</string>
        <key>ProgramArguments</key>
        <array>
            <string>{{bin_dir}}/funes</string>
            <string>daemon</string>
        </array>
        <key>EnvironmentVariables</key>
        <dict>
            <key>FUNES_DATA_DIR</key>
            <string>{{data_dir}}</string>
        </dict>
        <key>RunAtLoad</key>
        <true/>
        <key>KeepAlive</key>
        <true/>
        <key>StandardOutPath</key>
        <string>{{data_dir}}/daemon.log</string>
        <key>StandardErrorPath</key>
        <string>{{data_dir}}/daemon.log</string>
    </dict>
    </plist>
    EOF
    uid="$(id -u)"
    launchctl bootout "gui/${uid}/{{plist_label}}" 2>/dev/null || true
    for _ in $(seq 1 30); do
        launchctl print "gui/${uid}/{{plist_label}}" >/dev/null 2>&1 || break
        sleep 0.1
    done
    launchctl bootstrap "gui/${uid}" "{{plist_path}}"
    echo "Installed and started {{plist_label}} ({{plist_path}})"

# Stop and remove the macOS launchd user daemon
uninstall-daemon:
    #!/usr/bin/env bash
    set -euo pipefail
    uid="$(id -u)"
    launchctl bootout "gui/${uid}/{{plist_label}}" 2>/dev/null || true
    rm -f "{{plist_path}}"
    echo "Removed {{plist_label}}"

# Show macOS launchd daemon status
daemon-status:
    launchctl print "gui/$(id -u)/{{plist_label}}"

# Build and install binary, pi extension, and launchd daemon
install: install-bin install-pi install-daemon
