#!/bin/sh
# What `python deploy/ci.py` needs on a fresh Debian or Ubuntu machine beside uv, Go, rustup, Node and a container
# engine. Other systems: the same programs from your own package manager.
set -eu
export DEBIAN_FRONTEND=noninteractive
sudo apt-get update -qq
sudo apt-get install -y -qq --no-install-recommends postgresql-16 postgresql-contrib-16 unixodbc odbc-postgresql openssh-server
sudo systemctl disable --now postgresql ssh 2>/dev/null || true   # the tests start their own
sudo mkdir -p /run/sshd
go install github.com/google/osv-scanner/v2/cmd/osv-scanner@"${OSV_SCANNER_VERSION:-v2.8.0}"
uv sync --all-packages --all-groups --all-extras --inexact --frozen
