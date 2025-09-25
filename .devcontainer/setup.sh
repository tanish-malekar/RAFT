#!/usr/bin/env bash
set -euo pipefail
export DEBIAN_FRONTEND=noninteractive

apt-get update
apt-get install -y \
  git \
  pkg-config \
  build-essential \
  clang \
  libapr1-dev libaprutil1-dev \
  libboost-all-dev \
  libyaml-cpp-dev \
  libjemalloc-dev \
  python3-dev \
  python3-pip \
  python3-wheel \
  python3-setuptools \
  libgoogle-perftools-dev \
  cmake \
  ca-certificates

# pip deps (ok if file absent for some labs)
pip3 install -r requirements.txt || true
