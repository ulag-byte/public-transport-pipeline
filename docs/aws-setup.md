# AWS and server setup

How the collector's AWS resources and EC2 server were set up (Session 2, 2026-10-26). Commands are for PowerShell on the laptop unless marked "on the server". Run them from the repository root.

Already existing before this: account 161464500203, region eu-central-1, EC2 instance `transit-collector` (`i-087f7873326051e0f`), Elastic IP 3.79.198.242, key pair `transit-key`, cost budget.

## 1. S3 bucket (raw archive)

```powershell
aws s3api create-bucket --bucket transit-pipeline-raw-161464500203 --region eu-central-1 --create-bucket-configuration LocationConstraint=eu-central-1
```

The account ID in the name makes it globally unique. New buckets block all public access and encrypt objects (SSE-S3) by default; check both:

```powershell
aws s3api get-public-access-block --bucket transit-pipeline-raw-161464500203
aws s3api get-bucket-encryption --bucket transit-pipeline-raw-161464500203
```

All four public-access settings must be `true`; encryption must show `AES256`.

## 2. IAM role for the server (write-only)

```powershell
aws iam create-role --role-name transit-collector-role --assume-role-policy-document file://infra/aws/ec2-trust-policy.json
aws iam put-role-policy --role-name transit-collector-role --policy-name write-raw-archive --policy-document file://infra/aws/collector-s3-policy.json
aws iam create-instance-profile --instance-profile-name transit-collector-profile
aws iam add-role-to-instance-profile --instance-profile-name transit-collector-profile --role-name transit-collector-role
```

- `ec2-trust-policy.json`: who may use the role (only EC2 instances).
- `collector-s3-policy.json`: what the role may do (only `s3:PutObject` under `raw/` in the archive bucket).
- An instance profile is the container EC2 uses to hand a role to a server.

Wait about 10 seconds (IAM changes take a moment to spread), then attach it to the server:

```powershell
aws ec2 associate-iam-instance-profile --region eu-central-1 --instance-id i-087f7873326051e0f --iam-instance-profile Name=transit-collector-profile
```

## 3. Connect to the server

OpenSSH refuses a key file that other Windows users can read. One-time fix (key path as on the laptop):

```powershell
icacls "C:\Qulification-project-archive\transit-key.pem" /inheritance:r /grant:r "$($env:USERNAME):R"
ssh -i "C:\Qulification-project-archive\transit-key.pem" ubuntu@3.79.198.242
```

If SSH times out, the laptop's public IP probably changed: update the SSH rule in security group `launch-wizard-1` to "My IP".

## 4. Install the collector

On the server:

```bash
sudo apt update && sudo apt install -y python3-venv
sudo mkdir -p /opt/transit-collector && sudo chown ubuntu:ubuntu /opt/transit-collector
```

On the laptop, copy the code and config (deploy from a committed state):

```powershell
scp -i "C:\Qulification-project-archive\transit-key.pem" -r collector config ubuntu@3.79.198.242:/opt/transit-collector/
```

On the server:

```bash
cd /opt/transit-collector
python3 -m venv .venv
.venv/bin/pip install -r collector/requirements.txt
COLLECTOR_BUCKET=transit-pipeline-raw-161464500203 AWS_DEFAULT_REGION=eu-central-1 .venv/bin/python collector/collector.py --once
```

The `--once` test must print `saved 2/2 feeds`. Then install and start the service:

```bash
sudo cp collector/transit-collector.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now transit-collector
journalctl -u transit-collector -f
```

## 5. Checks

On the laptop, list today's files (new ones every 30 s):

```powershell
aws s3 ls s3://transit-pipeline-raw-161464500203/raw/city=boston/feed=trip_updates/date=<YYYY-MM-DD>/ | Select-Object -Last 5
```

Reboot test: `sudo reboot` on the server, wait a minute, reconnect, `systemctl status transit-collector` must say `active (running)`, and new files must keep appearing.

## Updating the collector later

Copy the changed files with the same `scp` command, then on the server: `sudo systemctl restart transit-collector` (and `sudo systemctl daemon-reload` first if the .service file changed).
