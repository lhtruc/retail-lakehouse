param([ValidatePattern('^\d{4}-(0[1-9]|1[0-2])$')][string]$Month='2016-07',[ValidateRange(3,20)][int]$Runs=5)
$ErrorActionPreference='Stop'
Set-Location -LiteralPath $PSScriptRoot
function Run-Native([string]$Program,[string[]]$Arguments) {
    $ErrorActionPreference='Continue'
    $PSNativeCommandUseErrorActionPreference=$false
    & $Program @Arguments 2>&1 | ForEach-Object {[string]$_}
    if($LASTEXITCODE -ne 0){throw "$Program failed (exit $LASTEXITCODE)"}
}
$stamp=(Get-Date -Format 'yyyyMMdd-HHmmss')+'-'+[guid]::NewGuid().ToString('N').Substring(0,6)
$out="docs/benchmark/paired-$Month-$stamp"
$remote="/tmp/retail-benchmark-$stamp"
New-Item -ItemType Directory -Path $out -Force | Out-Null
Run-Native 'docker' @('compose','ps','-a')
$master=Invoke-RestMethod 'http://127.0.0.1:8080/json/' -TimeoutSec 10
if($master.status -ne 'ALIVE' -or $master.aliveworkers -lt 2 -or @($master.activeapps).Count -gt 0){throw 'Benchmark requires at least two live Spark workers and no other active Spark app.'}
$failure=$null
try {
    Run-Native 'docker' @('compose','exec','-T','master','spark-submit','--driver-memory','768m','--executor-memory','768m','--conf','spark.cores.max=2','--conf','spark.sql.shuffle.partitions=96','/opt/jobs/gold/benchmark_sql.py','--month',$Month,'--runs',"$Runs",'--out',$remote) | Tee-Object -FilePath (Join-Path $out 'execution.log')
} catch {$failure=$_;Write-Warning $_.Exception.Message}
try { Run-Native 'docker' @('compose','cp',"master:$remote/.",$out) } catch {Write-Warning "Could not copy result artifacts: $($_.Exception.Message)";if(-not $failure){throw}}
if($failure){throw $failure}
$state=Get-Content (Join-Path $out 'status.json') -Raw | ConvertFrom-Json
if($state.state -ne 'passed'){throw "Benchmark did not complete: $($state.state)"}
Write-Host "Results saved to $out"
Get-Content (Join-Path $out 'report.md')
