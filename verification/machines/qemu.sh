#!/bin/bash
# Download QEMU from the host's signed APT repositories without installing it.
set -euo pipefail
export LC_ALL=C
mkdir -p "$1"/{lists/partial,debs}
cd "$1"
apt=(apt-get -c "$PWD/apt.conf")
cat >apt.conf <<CONF
Dir::State::lists "$PWD/lists";
Dir::Cache::pkgcache "";
Dir::Cache::srcpkgcache "";
Acquire::Languages "none";
#clear APT::Update::Post-Invoke;
#clear APT::Update::Post-Invoke-Success;
CONF
"${apt[@]}" update
packages=(qemu-system-x86 qemu-utils)
cd debs
{ "${apt[@]}" -s --no-install-recommends install "${packages[@]}" | awk '/^Inst /{print $2}'
  printf '%s\n' "${packages[@]}" qemu-system-data seabios; } | sort -u | xargs "${apt[@]}" download
for deb in *.deb; do dpkg-deb -x "$deb" ../unpacked; done
mv ../unpacked ../qemu
