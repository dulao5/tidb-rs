#!/usr/bin/env bash
# Installs what a weekly job needs to run a playground on a GitHub runner: tiup with the cluster
# components, sysbench, the MySQL client and PyMySQL.
#
#   tools/weekly/install-tools.sh [more tiup components, e.g. tiflash:v8.5.8]
#
# Needs TIUP_VERSION_PLAYGROUND, GITHUB_PATH and GITHUB_ENV (.github/workflows/weekly.yml).
set -eo pipefail

curl --proto '=https' --tlsv1.2 -sSf https://tiup-mirrors.pingcap.com/install.sh | sh
echo "$HOME/.tiup/bin" >> "$GITHUB_PATH"
export PATH=$HOME/.tiup/bin:$PATH
# Fetch the mirror's root of trust and the components up front, with retries: the
# first run failed with "no trusted root in the local manifests" when playground
# downloaded them itself.
for i in 1 2 3 4 5; do
  tiup mirror set https://tiup-mirrors.pingcap.com \
    && tiup install playground bench "tikv:$TIUP_VERSION_PLAYGROUND" "tidb:$TIUP_VERSION_PLAYGROUND" \
       "$@" \
    && break
  echo "::warning::tiup install failed (attempt $i)"; sleep 10
done
# PD separately: on 2026-12-11 the mirror served a snapshot naming pd.json version 8003
# while 8003.pd.json returned 404, so `tiup install pd` failed for every version. The
# release tarball itself was still served; fall back to it and hand the binary to
# scripts/playground.sh (PLAYGROUND_PD_BIN -> --pd.binpath). Unverified by the tiup
# manifest signature, hence the warning.
if ! { tiup install "pd:$TIUP_VERSION_PLAYGROUND" || { sleep 10; tiup install "pd:$TIUP_VERSION_PLAYGROUND"; }; }; then
  arch=$(uname -m); case "$arch" in x86_64) arch=amd64;; aarch64) arch=arm64;; esac
  mkdir -p "$HOME/pd-fallback"
  curl --proto '=https' --tlsv1.2 -fsSL --retry 5 \
    "https://tiup-mirrors.pingcap.com/pd-${TIUP_VERSION_PLAYGROUND}-linux-${arch}.tar.gz" \
    | tar -xz -C "$HOME/pd-fallback"
  test -x "$HOME/pd-fallback/pd-server"
  echo "PLAYGROUND_PD_BIN=$HOME/pd-fallback/pd-server" >> "$GITHUB_ENV"
  echo "::warning::tiup install pd failed; using the mirror tarball pd-${TIUP_VERSION_PLAYGROUND}-linux-${arch} via --pd.binpath"
fi
tiup list --installed
sudo apt-get -o Acquire::Retries=5 update || true
sudo apt-get -o Acquire::Retries=5 install -y --no-install-recommends sysbench mysql-client \
  || echo "::warning::apt-get install failed"
python3 -m pip install --user pymysql
sudo -n true && echo "passwordless sudo: yes"
