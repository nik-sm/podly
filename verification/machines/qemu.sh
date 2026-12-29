#!/bin/bash
# Download QEMU from Debian into the folder $1, without installing anything.
# apt checks the signatures.
set -euo pipefail
export LC_ALL=C APT_CONFIG=$1/apt.conf
mkdir -p "$1"/{lists/partial,debs}
cd "$1"
cat >apt.conf <<CONF
Dir::State::lists "$1/lists";
Dir::Cache::pkgcache "";
Dir::Cache::srcpkgcache "";
Dir::Etc::sourcelist "$1/sources.list";
Dir::Etc::sourceparts "-";
Acquire::Languages "none";
#clear APT::Update::Post-Invoke;
#clear APT::Update::Post-Invoke-Success;
CONF
echo 'deb https://deb.debian.org/debian trixie main' >sources.list
apt-get update
packages=(qemu-system-x86 qemu-utils)
cd debs
{ apt-get -s --no-install-recommends install "${packages[@]}" | awk '/^Inst /{print $2}'
  printf '%s\n' "${packages[@]}" qemu-system-data seabios; } | sort -u | xargs apt-get download
for deb in *.deb; do dpkg-deb -x "$deb" ../unpacked; done
mv ../unpacked ../qemu
