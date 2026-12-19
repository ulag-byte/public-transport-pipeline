#!/usr/bin/env bash
# One-off setup of the processing server (Ubuntu 24.04): Python 3.12 venv with
# the pinned requirements, and the AWS CLI for uploading results to S3.
set -euo pipefail
cd "$(dirname "$0")/../.."

sudo apt-get update -q
sudo apt-get install -y -q python3.12-venv tmux
sudo snap install aws-cli --classic

python3.12 -m venv .venv
.venv/bin/python -m pip install -q --upgrade pip
.venv/bin/python -m pip install -q -r requirements.txt
.venv/bin/python -m pip check
echo "setup done: $(.venv/bin/python --version), $(aws --version)"
