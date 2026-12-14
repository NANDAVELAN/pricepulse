# Starts the hosted server and points CloudFront at its new address. See docs/deployment.md.
$ErrorActionPreference = 'Stop'
$env:AWS_DEFAULT_REGION = 'us-east-1'
$configFile = Join-Path ([IO.Path]::GetTempPath()) 'pricepulse-cloudfront.json'

function Assert-Ok($step) { if ($LASTEXITCODE -ne 0) { throw "$step failed" } }

$id = aws ec2 describe-instances --filters Name=tag:Name,Values=pricepulse-app Name=instance-state-name,Values=running,stopped --query 'Reservations[].Instances[].InstanceId' --output text
if (-not $id) { throw 'No running or stopped server named pricepulse-app was found' }
aws ec2 start-instances --instance-ids $id --query 'StartingInstances[].CurrentState.Name' --output text
Assert-Ok 'Starting the server'
aws ec2 wait instance-running --instance-ids $id
Assert-Ok 'Waiting for the server'
$address = aws ec2 describe-instances --instance-ids $id --query 'Reservations[].Instances[].PublicDnsName' --output text

# The public address changes on every stop and start, so CloudFront must be told the new one
$distribution = aws cloudfront list-distributions --query "DistributionList.Items[?Comment=='PricePulse Store Console'].Id" --output text
$current = aws cloudfront get-distribution-config --id $distribution | ConvertFrom-Json
Assert-Ok 'Reading the CloudFront settings'
$current.DistributionConfig.Origins.Items[0].DomainName = $address
[IO.File]::WriteAllText($configFile, ($current.DistributionConfig | ConvertTo-Json -Depth 20))
$site = aws cloudfront update-distribution --id $distribution --if-match $current.ETag --distribution-config "file://$configFile" --query Distribution.DomainName --output text
Assert-Ok 'Updating CloudFront'
"CloudFront is updating, which takes a few minutes..."
aws cloudfront wait distribution-deployed --id $distribution
Assert-Ok 'Waiting for CloudFront'
"Ready: https://$site"
