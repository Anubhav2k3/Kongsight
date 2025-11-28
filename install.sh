#!/usr/bin/env bash
set -euo pipefail

# -----------------------------
# kongsight install script
# -----------------------------

APP_NAME="kongsight"
INSTALL_DIR="${HOME}/.local/bin"

log() {
  printf "[*] %s\n" "$*" >&2
}

err() {
  printf "[!] %s\n" "$*" >&2
}

# 1. Check Go
if ! command -v go >/dev/null 2>&1; then
  err "Go is not installed or not in PATH. Install Go (e.g. 'sudo pacman -S go' or your distro equivalent) and re-run."
  exit 1
fi

# 2. Move to repo root (directory of this script)
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

log "Installing ${APP_NAME} from: ${SCRIPT_DIR}"

# 3. Ensure we have a Go module
if [[ ! -f "go.mod" ]]; then
  log "No go.mod found. Initializing Go module..."
  go mod init "${APP_NAME}" >/dev/null 2>&1 || {
    err "Failed to run 'go mod init'."
    exit 1
  }
fi

log "Tidying Go modules..."
go mod tidy >/dev/null 2>&1 || {
  err "Failed to run 'go mod tidy'."
  exit 1
}

# 4. Detect main files
MAIN_FILES=()

if [[ -f "kong_sight.go" ]]; then
  MAIN_FILES+=("kong_sight.go")
fi

if [[ -f "main.go" ]]; then
  MAIN_FILES+=("main.go")
fi

if [[ ${#MAIN_FILES[@]} -eq 0 ]]; then
  err "No entry file found (expected 'kong_sight.go' or 'main.go')."
  exit 1
fi

log "Using main files: ${MAIN_FILES[*]}"

# 5. Build binary
log "Building ${APP_NAME}..."
go build -o "${APP_NAME}" "${MAIN_FILES[@]}" || {
  err "Go build failed."
  exit 1
}

if [[ ! -x "./${APP_NAME}" ]]; then
  err "Build completed but '${APP_NAME}' binary is not executable."
  exit 1
fi

log "Build successful: ${SCRIPT_DIR}/${APP_NAME}"

# 6. Install to ~/.local/bin
mkdir -p "${INSTALL_DIR}"

log "Installing to ${INSTALL_DIR}..."
cp -f "${APP_NAME}" "${INSTALL_DIR}/"

# 7. Check PATH
case ":${PATH}:" in
  *:"${INSTALL_DIR}":*)
    log "Installation complete. '${APP_NAME}' is available on PATH."
    ;;
  *)
    err "Installation complete, but ${INSTALL_DIR} is NOT in your PATH."
    err "Add this to your shell config (~/.bashrc, ~/.zshrc, etc.):"
    echo "  export PATH=\"${INSTALL_DIR}:\$PATH\""
    ;;
esac

log "Done. Try: ${APP_NAME} --help"
