#!/bin/sh
# Usage: [TARGET_ARCH=<arch>] [GLIBC_VERSION=<x.y>] bash .ci/packages.sh <deb|rpm>
# Requires zig at /opt/zig/zig for glibc pinning and cross-compilation.

set -e -u -x

pkgtype="${1:-}"
CONCURRENCY="$(nproc)"

# Only forward an explicit version. When BEEGFS_INDEX_VERSION is unset, CMake
# derives it from `git describe` and marks the build as a development build
# (Debian epoch 19). Setting it explicitly marks a production build (epoch 20).
if [ -n "${BEEGFS_INDEX_VERSION:-}" ]; then
    VERSION_ARG="-DBEEGFS_INDEX_VERSION=${BEEGFS_INDEX_VERSION}"
else
    VERSION_ARG=""
fi

if [ "${pkgtype}" = "deb" ]; then
    generator="DEB"
elif [ "${pkgtype}" = "rpm" ]; then
    generator="RPM"
else
    echo "Invalid package type: $pkgtype"; exit 1
fi

NATIVE_ARCH="$(uname -m)"
TARGET_ARCH="${TARGET_ARCH:-${NATIVE_ARCH}}"
GLIBC_VERSION="${GLIBC_VERSION:-2.28}"

if [ -x "/opt/zig/zig" ]; then
    ZIG_WRAPPER="$(mktemp -d)/zigcc-${TARGET_ARCH}"
    printf '#!/bin/sh\nexec /opt/zig/zig cc -target %s-linux-gnu.%s -fno-sanitize=all "$@"\n' \
        "${TARGET_ARCH}" "${GLIBC_VERSION}" > "${ZIG_WRAPPER}"
    chmod +x "${ZIG_WRAPPER}"
    export CC="${ZIG_WRAPPER}"
fi

# Inject a wrapper features.h to pin __GLIBC_MINOR__ to the target version.
# Without this, the host glibc headers redirect sscanf to a versioned symbol
# (e.g. __isoc23_sscanf on glibc >= 2.38) that is absent from the older target
# glibc we link against under -D_GNU_SOURCE.
if [ -n "${CC:-}" ] && "${CC}" --version 2>/dev/null | grep -qi "zig"; then
    GLIBC_FIX_DIR="$(mktemp -d)"
    GLIBC_MINOR=$(echo "${GLIBC_VERSION}" | cut -d. -f2)
    printf '#include_next <features.h>\n#undef __GLIBC_MINOR__\n#define __GLIBC_MINOR__ %s\n' \
        "${GLIBC_MINOR}" > "${GLIBC_FIX_DIR}/features.h"
    export CFLAGS="${CFLAGS:+${CFLAGS} }-I${GLIBC_FIX_DIR} -fno-sanitize=all"
fi

case "${TARGET_ARCH}" in
  x86_64)  DEB_ARCH="amd64" ;;
  aarch64) DEB_ARCH="arm64" ;;
  *)       DEB_ARCH="${TARGET_ARCH}" ;;
esac
RPM_ARCH="${TARGET_ARCH}"

# --- Temporary diagnostics for the Ubuntu 26.04 runner multiarch failure. Remove once decided. ---
# Nothing here changes the build. Every command may fail. Output lines start with "### debug".
DEBUG_PKGS="gcc-16-base libstdc++6 libgcc-s1 libc6 libc6-i386 zlib1g zlib1g-dev libpcre2-8-0 libpcre2-dev libattr1 libattr1-dev"
DEBUG_PKGS_RE='(gcc-16-base|libstdc..6|libgcc-s1|libc6|libc6-i386|zlib1g|zlib1g-dev|libpcre2-8-0|libpcre2-dev|libattr1|libattr1-dev):amd64'

ci_debug_before_apt() {
    set +e +x
    echo "### debug image: ${ImageOS:-?} ${ImageVersion:-?}; $(. /etc/os-release; echo "${PRETTY_NAME}"); $(apt-get --version | head -1)"
    echo "### debug installed native versions"
    # shellcheck disable=SC2086
    dpkg-query -W -f='${Package}:${Architecture} ${Version} [${Multi-Arch}]\n' ${DEBUG_PKGS} 2>&1
    echo "### debug apt sources and pins as shipped by the image"
    for f in /etc/apt/sources.list /etc/apt/sources.list.d/* /etc/apt/apt-mirrors.txt /etc/apt/preferences /etc/apt/preferences.d/*; do
        [ -f "$f" ] && { echo "--- $f"; cat "$f"; }
    done
    echo "### debug apt config of interest"
    apt-config dump 2>/dev/null | grep -i -E 'snapshot|phased|default-release|solver|architecture'
    echo "### debug holds: $(apt-mark showhold 2>/dev/null | tr '\n' ' ')"
    echo "### debug package lists left by the image build (before our apt-get update)"
    ls /var/lib/apt/lists/ 2>/dev/null | grep -v -E '^(partial|lock|auxfiles)$'
    echo "### debug dpkg.log: how the native packages reached their versions"
    zcat -f /var/log/dpkg.log* 2>/dev/null | grep -E " (install|upgrade|downgrade) ${DEBUG_PKGS_RE} " | sort | tail -60
    echo "### debug apt history: the apt runs that touched them"
    zcat -f /var/log/apt/history.log* 2>/dev/null | awk -v RS= -v re="${DEBUG_PKGS_RE}" \
        '$0 ~ re { n=split($0,L,"\n"); for(i=1;i<=n;i++) if (L[i] ~ /^(Start-Date|Commandline)/) print L[i]; print "--" }' | tail -80
    set -e -x
}

ci_debug_after_apt_update() {
    set +e +x
    echo "### debug policy: installed vs candidate per source, native and ${DEB_ARCH}"
    # shellcheck disable=SC2086,SC2046
    apt-cache policy ${DEBUG_PKGS} $(for p in ${DEBUG_PKGS}; do echo "${p}:${DEB_ARCH}"; done) 2>&1
    echo "### debug simulated install, with versions (no change is made)"
    apt-get install -s -V -y --allow-downgrades "libpcre2-dev:${DEB_ARCH}" "libattr1-dev:${DEB_ARCH}" "zlib1g-dev:${DEB_ARCH}" 2>&1 \
        | grep -v -E '^(Inst|Conf|Remv) ' | head -80
    echo "### debug sysroot alternative: download only, nothing installed"
    d=$(mktemp -d)
    ( cd "$d" && apt-get download "libpcre2-dev:${DEB_ARCH}" "libpcre2-8-0:${DEB_ARCH}" "libattr1-dev:${DEB_ARCH}" \
          "libattr1:${DEB_ARCH}" "zlib1g-dev:${DEB_ARCH}" "zlib1g:${DEB_ARCH}" >/dev/null 2>&1; echo "### debug download exit $?"; ls )
    rm -rf "$d"
    set -e -x
}
# --- end diagnostics ---

EXTRA_CMAKE_ARGS=""
if [ "${TARGET_ARCH}" != "${NATIVE_ARCH}" ]; then
    if command -v apt-get >/dev/null 2>&1; then
        ci_debug_before_apt
        # Restrict existing sources to native arch before adding the foreign one.
        # Ubuntu 24.04+ uses deb822 format; older releases use sources.list.
        NATIVE_DEB_ARCH=$(dpkg --print-architecture)
        if [ -f "/etc/apt/sources.list.d/ubuntu.sources" ]; then
            if ! grep -q '^Architectures:' /etc/apt/sources.list.d/ubuntu.sources 2>/dev/null; then
                sudo sed -i "/^Types: deb/a Architectures: ${NATIVE_DEB_ARCH}" \
                    /etc/apt/sources.list.d/ubuntu.sources
            fi
        elif ! grep -q '\[arch=' /etc/apt/sources.list 2>/dev/null; then
            sudo sed -i "s|^deb |deb [arch=${NATIVE_DEB_ARCH}] |g" /etc/apt/sources.list
        fi

        sudo dpkg --add-architecture "${DEB_ARCH}"

        CODENAME=$(. /etc/os-release 2>/dev/null && echo "${VERSION_CODENAME:-noble}")
        case "${DEB_ARCH}" in
          amd64) CROSS_MIRROR="http://archive.ubuntu.com/ubuntu" ;;
          arm64) CROSS_MIRROR="http://ports.ubuntu.com/ubuntu-ports" ;;
          *)     CROSS_MIRROR="" ;;
        esac
        if [ -n "${CROSS_MIRROR}" ]; then
            APT_SRC="/etc/apt/sources.list.d/beegfs-cross-${DEB_ARCH}.list"
            if [ ! -f "${APT_SRC}" ]; then
                printf 'deb [arch=%s] %s %s main restricted universe\n' \
                    "${DEB_ARCH}" "${CROSS_MIRROR}" "${CODENAME}" | sudo tee "${APT_SRC}" > /dev/null
                printf 'deb [arch=%s] %s %s-updates main restricted universe\n' \
                    "${DEB_ARCH}" "${CROSS_MIRROR}" "${CODENAME}" | sudo tee -a "${APT_SRC}" > /dev/null
                printf 'deb [arch=%s] %s %s-security main restricted universe\n' \
                    "${DEB_ARCH}" "${CROSS_MIRROR}" "${CODENAME}" | sudo tee -a "${APT_SRC}" > /dev/null
            fi
        fi

        sudo apt-get update -q
        ci_debug_after_apt_update
        sudo apt-get install -y --allow-downgrades "libpcre2-dev:${DEB_ARCH}" "libattr1-dev:${DEB_ARCH}" "zlib1g-dev:${DEB_ARCH}"
    fi
    export PKG_CONFIG_PATH="/usr/lib/${TARGET_ARCH}-linux-gnu/pkgconfig${PKG_CONFIG_PATH:+:${PKG_CONFIG_PATH}}"
    EXTRA_CMAKE_ARGS="-DDEP_USE_JEMALLOC=OFF -DCROSS_COMPILE=ON"
fi

rm -rf build
mkdir build
cd build
# shellcheck disable=SC2086
cmake ../beegfs_deploy \
    -DPACKAGE_TYPE="${pkgtype}" \
    -DCMAKE_BUILD_TYPE=Release \
    ${VERSION_ARG} \
    -DDEB_ARCH="${DEB_ARCH}" \
    -DRPM_ARCH="${RPM_ARCH}" \
    ${EXTRA_CMAKE_ARGS}
make -j"${CONCURRENCY}"
cpack -G "${generator}"
