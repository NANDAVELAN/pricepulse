# Builds the console from this checkout and replaces the app on the hosted server. See docs/deployment.md.
$ErrorActionPreference = 'Stop'
$env:AWS_DEFAULT_REGION = 'us-east-1'
$bucket = 'nandy-pricepulse-bronze'
$key = 'deploy/pricepulse-app.tar.gz'
$console = Join-Path $PSScriptRoot '..\store-console'
$package = Join-Path ([IO.Path]::GetTempPath()) 'pricepulse-app.tar.gz'
$commandFile = Join-Path ([IO.Path]::GetTempPath()) 'pricepulse-redeploy.json'

function Assert-Ok($step) { if ($LASTEXITCODE -ne 0) { throw "$step failed" } }

Push-Location (Join-Path $console 'frontend')
try { npm run build; Assert-Ok 'Frontend build' } finally { Pop-Location }

# Windows tar by full path: Git's tar reads "C:" as a remote host
$tar = "$env:SystemRoot\System32\tar.exe"
& $tar -czf $package --exclude '.env*' --exclude '__pycache__' --exclude '.pytest_cache' --exclude 'tests' -C $console backend -C (Join-Path $console 'frontend') dist
Assert-Ok 'Packaging'
if (& $tar -tzf $package | Select-String '\.env') { throw 'The package contains a .env file, so nothing was uploaded' }

$id = aws ec2 describe-instances --filters Name=tag:Name,Values=pricepulse-app Name=instance-state-name,Values=running --query 'Reservations[].Instances[].InstanceId' --output text
if (-not $id) { throw 'The server is not running. Run deploy\pricepulse-cost.ps1 start first' }
aws s3api put-object --bucket $bucket --key $key --body $package --tagging 'Project=pricepulse' --query ETag --output text
Assert-Ok 'Upload'

$commands = @(
    'set -eu'
    'cd /opt/pricepulse'
    "aws s3 cp s3://$bucket/$key /tmp/app.tar.gz --region us-east-1 --only-show-errors"
    'rm -rf new; mkdir new'
    'tar -xzf /tmp/app.tar.gz -C new --no-same-owner'
    'venv/bin/pip install -q --no-cache-dir --disable-pip-version-check -r new/backend/requirements.txt'
    'rm -rf previous; mkdir previous'
    'mv backend dist previous/; mv new/backend new/dist .; rmdir new'
    'systemctl restart pricepulse'
    'for i in 1 2 3 4 5 6 7 8 9 10; do sleep 2; curl -sf http://127.0.0.1/api/health && exit 0; done'
    'journalctl -u pricepulse --no-pager | tail -20; exit 1'
)
[IO.File]::WriteAllText($commandFile, (@{ commands = $commands } | ConvertTo-Json))
$commandId = aws ssm send-command --instance-ids $id --document-name AWS-RunShellScript --parameters "file://$commandFile" --query Command.CommandId --output text
Assert-Ok 'Sending the deploy command'
aws ssm wait command-executed --command-id $commandId --instance-id $id
$ok = $LASTEXITCODE -eq 0
aws ssm get-command-invocation --command-id $commandId --instance-id $id --query '[StandardOutputContent,StandardErrorContent]' --output text
if (-not $ok) { throw 'The deploy did not finish. The output above shows why' }
'Deployed.'
