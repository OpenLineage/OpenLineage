#!/usr/bin/env bash
#
# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0
#
# Build script for OpenLineage SQL parser.
# It's assumed that it will be run in manylinux image: see https://github.com/pypa/manylinux
set -e

# Manylinux image has multiple "pythons" - in /opt/python directory.
# and create local virtualenv - it's easier to proceed in venv than use python behind long absolute path
echo "Using Python ${PYTHON_VERSION:-3.10}"
"python${PYTHON_VERSION:-3.10}" -m venv .env
source .env/bin/activate

# Maturin is build tool that we're using. It can build python wheels based on standard Rust Cargo.toml.
python -m pip install maturin

# Install Rust
curl https://sh.rustup.rs -sSf | sh -s -- -y
source "$HOME"/.cargo/env

# Disable incremental compilation, since it causes issues.
export CARGO_INCREMENTAL=0

# Run test if indicated to do so.
if [[ $RUN_TESTS = true ]]; then
  echo "Running tests"
  cargo test --no-default-features
  echo "Running cargo clippy with all features"
  cargo clippy --all-targets --all-features -- -D warnings
  echo "Running cargo fmt with --check"
  cargo fmt -- --check
fi

# Build release wheels
cd iface-py
maturin build --interpreter "python${PYTHON_VERSION:-3.10}" --sdist --out target/wheels --release --strip --compatibility manylinux_2_28

ls -halt target/wheels

# Verify that it imports properly
echo "Verifying that the package imports properly"
mkdir -p target/temp
mv target/wheels/*.tar.gz target/temp
python --version
# Install the wheel directly to avoid platform compatibility checks during verification
python -m pip install target/wheels/*.whl --force-reinstall
python -c "import openlineage_sql"
mv target/temp/*.tar.gz target/wheels
echo "all good"
