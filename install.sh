#!/bin/sh
set -eu

REPO="PierreOliveira1/kairo"
API_URL="https://api.github.com/repos/${REPO}/releases/latest"
DOWNLOAD_BASE="https://github.com/${REPO}/releases/download"

err() {
    printf 'error: %s\n' "$*" >&2
    exit 1
}

need() {
    command -v "$1" >/dev/null 2>&1 || err "required command not found: $1"
}

need curl
need tar
need uname
need mktemp

OS=$(uname -s)
ARCH=$(uname -m)

case "${OS}:${ARCH}" in
    Darwin:arm64)
        TARGET="aarch64-apple-darwin"
        ;;
    Darwin:x86_64)
        TARGET="x86_64-apple-darwin"
        ;;
    Linux:x86_64 | Linux:amd64)
        TARGET="x86_64-unknown-linux-gnu"
        ;;
    Linux:aarch64 | Linux:arm64)
        TARGET="aarch64-unknown-linux-gnu"
        ;;
    *)
        err "unsupported platform: ${OS} ${ARCH}"
        ;;
esac

if [ -n "${KAIRO_VERSION:-}" ]; then
    case "${KAIRO_VERSION}" in
        v*)
            TAG="${KAIRO_VERSION}"
            ;;
        *)
            TAG="v${KAIRO_VERSION}"
            ;;
    esac
else
    LATEST=$(curl -fsSL "${API_URL}") || err "failed to query the latest release"
    TAG=$(printf '%s\n' "${LATEST}" | sed -n 's/.*"tag_name"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' | head -n 1)
    [ -n "${TAG}" ] || err "could not determine the latest release tag"
fi

ASSET="kairo-${TAG}-${TARGET}.tar.gz"
CHECKSUMS="checksums.txt"

TMPDIR=$(mktemp -d)
trap 'rm -rf "$TMPDIR"' EXIT

printf 'Downloading %s\n' "${ASSET}"
curl -fsSL -o "${TMPDIR}/${ASSET}" "${DOWNLOAD_BASE}/${TAG}/${ASSET}" \
    || err "failed to download ${ASSET}"
curl -fsSL -o "${TMPDIR}/${CHECKSUMS}" "${DOWNLOAD_BASE}/${TAG}/${CHECKSUMS}" \
    || err "failed to download ${CHECKSUMS}"

EXPECTED=$(awk -v asset="${ASSET}" '
    {
        name = $2
        sub(/^\*/, "", name)
        if (name == asset) {
            print $1
            exit
        }
    }
' "${TMPDIR}/${CHECKSUMS}")

[ -n "${EXPECTED}" ] || err "no checksum found for ${ASSET}"

if command -v sha256sum >/dev/null 2>&1; then
    ACTUAL=$(sha256sum "${TMPDIR}/${ASSET}" | awk '{ print $1 }')
elif command -v shasum >/dev/null 2>&1; then
    ACTUAL=$(shasum -a 256 "${TMPDIR}/${ASSET}" | awk '{ print $1 }')
else
    err "sha256sum or shasum is required to verify the download"
fi

[ "${EXPECTED}" = "${ACTUAL}" ] || err "sha256 mismatch for ${ASSET}"

tar -xzf "${TMPDIR}/${ASSET}" -C "${TMPDIR}" kairo
[ -f "${TMPDIR}/kairo" ] || err "the archive did not contain the kairo binary"

INSTALL_DIR="${KAIRO_INSTALL_DIR:-${HOME}/.local/bin}"
mkdir -p "${INSTALL_DIR}"

if command -v install >/dev/null 2>&1; then
    install -m 0755 "${TMPDIR}/kairo" "${INSTALL_DIR}/kairo"
else
    mv "${TMPDIR}/kairo" "${INSTALL_DIR}/kairo"
    chmod 0755 "${INSTALL_DIR}/kairo"
fi

if VERSION_OUTPUT=$("${INSTALL_DIR}/kairo" --version 2>/dev/null); then
    printf 'Installed: %s\n' "${VERSION_OUTPUT}"
else
    printf 'Installed kairo %s to %s\n' "${TAG}" "${INSTALL_DIR}"
fi

case ":${PATH}:" in
    *":${INSTALL_DIR}:"*)
        ;;
    *)
        printf 'warning: %s is not on your PATH\n' "${INSTALL_DIR}" >&2
        printf 'add it to your shell profile, for example: export PATH="%s:$PATH"\n' "${INSTALL_DIR}" >&2
        ;;
esac

if [ "${KAIRO_SKIP_SKILL_INSTALL:-0}" != "1" ]; then
    "${INSTALL_DIR}/kairo" install \
        || err "failed to install the Kairo skill (set KAIRO_SKIP_SKILL_INSTALL=1 to skip)"
    printf 'Skill installed for Claude Code, Codex, Antigravity, OpenCode, and ~/.agents/skills.\n'
else
    printf 'Skill install skipped (KAIRO_SKIP_SKILL_INSTALL=1). Run kairo install when ready.\n'
fi

printf 'Next: kairo daemon status || kairo daemon start --background\n'
