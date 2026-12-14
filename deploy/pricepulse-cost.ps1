<#
Shows what costs money in AWS, and stops or starts the parts that can be paused. See docs/deployment.md.

  .\deploy\pricepulse-cost.ps1 status
  .\deploy\pricepulse-cost.ps1 stop -WhatIf    shows what stop would do
  .\deploy\pricepulse-cost.ps1 stop
  .\deploy\pricepulse-cost.ps1 start
#>
[CmdletBinding(SupportsShouldProcess)]
param([Parameter(Mandatory)][ValidateSet('status', 'stop', 'start')][string]$Action)

$ErrorActionPreference = 'Stop'
$env:AWS_DEFAULT_REGION = 'us-east-1'
$scheduleName = 'pricepulse-pos-every-15-min'

function Invoke-Aws {
    # PowerShell turns an unquoted a,b into a list, so join it back for the AWS CLI
    $arguments = $args | ForEach-Object { $_ -join ',' }
    $out = aws @arguments --output json
    if ($LASTEXITCODE -ne 0) { throw "aws $($args[0]) $($args[1]) failed" }
    # Windows PowerShell 5.1 passes a JSON list on as one object; going through a variable unrolls it
    $result = ($out -join "`n") | ConvertFrom-Json
    $result
}

function Get-Server {
    Invoke-Aws ec2 describe-instances --filters Name=tag:Name,Values=pricepulse-app Name=instance-state-name,Values=pending,running,stopping,stopped --query 'Reservations[].Instances[].{Id:InstanceId,State:State.Name}'
}

function Get-RunningWork {
    foreach ($job in Invoke-Aws glue get-jobs --query 'Jobs[].Name') {
        $runs = Invoke-Aws glue get-job-runs --job-name $job --max-items 20 --query "JobRuns[?JobRunState=='RUNNING' || JobRunState=='STARTING' || JobRunState=='WAITING'].Id"
        if ($runs) { "Glue job '$job'" }
    }
    foreach ($machine in Invoke-Aws stepfunctions list-state-machines --query 'stateMachines[].{Name:name,Arn:stateMachineArn}') {
        if (Invoke-Aws stepfunctions list-executions --state-machine-arn $machine.Arn --status-filter RUNNING --max-items 1 --query 'executions[].name') { "Step Functions '$($machine.Name)'" }
    }
}

function Show-RunningWork {
    $work = @(Get-RunningWork)
    if ($work) { $work | ForEach-Object { Write-Warning "$_ is running and billing. It ends by itself; this script never stops it halfway." } }
}

function Show-Status {
    $server = Get-Server
    $schedule = Invoke-Aws scheduler get-schedule --name $scheduleName
    $endpoints = @(Invoke-Aws ec2 describe-vpc-endpoints --query "VpcEndpoints[?VpcEndpointType=='Interface' && !RequesterManaged].{Name:ServiceName,Zones:length(SubnetIds)}")
    $now = [DateTime]::UtcNow
    $rpuSeconds = Invoke-Aws cloudwatch get-metric-statistics --namespace AWS/Redshift-Serverless --metric-name ComputeSeconds --dimensions Name=Workgroup,Value=pricepulse-wg --start-time $now.AddDays(-7).ToString('s') --end-time $now.ToString('s') --period 604800 --statistics Sum --query 'sum(Datapoints[].Sum)'

    # Prices: us-east-1 list prices, December 2026
    $rows = @(
        [pscustomobject]@{ Resource = 'Server pricepulse-app'; State = if ($server) { $server.State } else { 'not found' }; Cost = if ($server.State -eq 'running') { '$0.32 a day + disk' } else { 'disk only, $0.64 a month' }; Stop = 'yes' }
        [pscustomobject]@{ Resource = "Schedule $scheduleName"; State = $schedule.State; Cost = 'a Glue run every 15 minutes when enabled'; Stop = 'yes' }
        [pscustomobject]@{ Resource = 'Redshift pricepulse-wg'; State = 'starts on demand'; Cost = 'at least ${0:n2} in the last 7 days' -f ($rpuSeconds / 3600 * 0.375); Stop = 'no: stops by itself when nothing queries it' }
        foreach ($e in $endpoints) {
            [pscustomobject]@{ Resource = "VPC endpoint $($e.Name.Split('.')[-1])"; State = 'always on'; Cost = '${0:n2} a day' -f ($e.Zones * 0.24); Stop = 'no: can only be deleted' }
        }
        [pscustomobject]@{ Resource = 'Firehose, SQS, SNS, Lambda'; State = 'idle until used'; Cost = 'per use only, close to $0'; Stop = 'not needed' }
    )
    $rows | Format-Table -AutoSize -Wrap

    # Nothing here is part of the project today. If one appears, it bills by the hour.
    $unexpected = [ordered]@{
        'Kinesis data stream (can only be deleted)' = { Invoke-Aws kinesis list-streams --query 'StreamNames' }
        'NAT gateway'                               = { Invoke-Aws ec2 describe-nat-gateways --filter Name=state,Values=available --query 'NatGateways[].NatGatewayId' }
        'Elastic IP'                                = { Invoke-Aws ec2 describe-addresses --query 'Addresses[].PublicIp' }
        'Other running server'                      = { Invoke-Aws ec2 describe-instances --filters Name=instance-state-name,Values=running --query "Reservations[].Instances[?!(Tags[?Key=='Name' && Value=='pricepulse-app'])][].InstanceId" }
        'SageMaker endpoint'                        = { Invoke-Aws sagemaker list-endpoints --query 'Endpoints[].EndpointName' }
        'Enabled Glue trigger'                      = { Invoke-Aws glue get-triggers --query "Triggers[?State=='ACTIVATED'].Name" }
    }
    foreach ($kind in $unexpected.Keys) {
        foreach ($name in & $unexpected[$kind]) { Write-Warning "${kind}: $name may be billing by the hour. This script does not manage it." }
    }
    Show-RunningWork
}

switch ($Action) {
    'status' { Show-Status }
    'stop' {
        $schedule = Invoke-Aws scheduler get-schedule --name $scheduleName
        if ($schedule.State -eq 'DISABLED') { "Already disabled: schedule $scheduleName" }
        elseif ($PSCmdlet.ShouldProcess("schedule $scheduleName", 'Disable')) {
            $schedule.State = 'DISABLED'
            $file = Join-Path ([IO.Path]::GetTempPath()) 'pricepulse-schedule.json'
            [IO.File]::WriteAllText($file, ($schedule | Select-Object -ExcludeProperty Arn, CreationDate, LastModificationDate -Property * | ConvertTo-Json -Depth 20))
            Invoke-Aws scheduler update-schedule --cli-input-json "file://$file" | Out-Null
            "Disabled: schedule $scheduleName"
        }

        $server = Get-Server
        if ($server.State -ne 'running') { "Not running: server pricepulse-app" }
        elseif ($PSCmdlet.ShouldProcess("server pricepulse-app ($($server.Id))", 'Stop')) {
            Invoke-Aws ec2 stop-instances --instance-ids $server.Id | Out-Null
            'Stopped: server pricepulse-app. The site is offline until you run start'
        }
        Show-RunningWork
    }
    'start' {
        if ($PSCmdlet.ShouldProcess('server pricepulse-app and CloudFront', 'Start')) { & (Join-Path $PSScriptRoot 'start-server.ps1') }
        "The schedule $scheduleName stays as it is, because each run costs money. Enable it in the EventBridge Scheduler console if you want it."
    }
}
