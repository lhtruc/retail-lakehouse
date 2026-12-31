param(
    [ValidatePattern('^[0-9]{4}-(0[1-9]|1[0-2])$')]
    [string]$Month = '2016-07',
    [string]$Archive,
    [switch]$SkipBuild,
    [switch]$ResumeSales
)
$ErrorActionPreference = 'Stop'
Set-Location -LiteralPath $PSScriptRoot
if ($Month -lt '2013-01' -or $Month -gt '2016-07') {
    throw 'Choose a batch month from 2013-01 through 2016-07.'
}

function Invoke-Checked {
    param([string]$Program, [string[]]$Arguments)
    # Windows PowerShell 5.1 may represent native stderr as an ErrorRecord,
    # even for harmless progress messages. Check the native exit code instead.
    $ErrorActionPreference = 'Continue'
    $PSNativeCommandUseErrorActionPreference = $false
    & $Program @Arguments 2>&1 | ForEach-Object { [string]$_ }
    $exitCode = $LASTEXITCODE
    if ($exitCode -ne 0) { throw "$Program failed (exit $exitCode)" }
}

$raw = Join-Path $PSScriptRoot 'raw-data'
$staging = Join-Path $raw '.favorita-download'
New-Item -ItemType Directory -Path $raw,$staging -Force | Out-Null
$required = @('sales.csv','transactions.csv','stores.csv','items.csv','holidays_events.csv','oil.csv')
$original = @('train.csv','transactions.csv','stores.csv','items.csv','holidays_events.csv','oil.csv')

if (-not (Test-Path (Join-Path $raw 'hourly_weights.csv'))) {
    $weights = Join-Path (Split-Path $PSScriptRoot -Parent) 'hourly_weights.csv'
    if (-not (Test-Path -LiteralPath $weights)) { throw 'Missing hourly_weights.csv' }
    Copy-Item -LiteralPath $weights -Destination $raw
}
if ((Test-Path (Join-Path $raw 'train.csv')) -and -not (Test-Path (Join-Path $raw 'sales.csv'))) {
    Rename-Item -LiteralPath (Join-Path $raw 'train.csv') -NewName 'sales.csv'
}

function Missing-Data {
    @($required | Where-Object {
        $file = Join-Path $raw $_
        -not (Test-Path -LiteralPath $file -PathType Leaf) -or (Get-Item -LiteralPath $file).Length -eq 0
    })
}

function Extract-RequestedFiles {
    param([string]$ZipPath)
    # Extract only known competition data entries, not unrelated files.
    $entries = @(Invoke-Checked 'tar.exe' @('-tf', $ZipPath))
    foreach ($name in $original) {
        $allowed = @($name, "$name.7z")
        $entry = $entries | Where-Object { $_ -in $allowed } | Select-Object -First 1
        if ($entry) {
            $out = Join-Path $staging $entry
            if (-not (Test-Path -LiteralPath $out)) {
                Invoke-Checked 'tar.exe' @('-xf', $ZipPath, '-C', $staging, $entry)
            }
        }
    }
}

if (Missing-Data) {
    if ($Archive) {
        $zip = (Resolve-Path -LiteralPath $Archive).Path
        Extract-RequestedFiles $zip
    } else {
        # Reuse a prior successful download if present.
        $zip = Join-Path $staging 'favorita-grocery-sales-forecasting.zip'
        if (-not (Test-Path -LiteralPath $zip)) {
            Write-Host '[Download] Kaggle account and competition access required.'
            if (Get-Command kaggle -ErrorAction SilentlyContinue) {
                Invoke-Checked 'kaggle' @('competitions','download','-c','favorita-grocery-sales-forecasting','-p',$staging)
            } elseif (Get-Command uvx -ErrorAction SilentlyContinue) {
                Invoke-Checked 'uvx' @('--from','kaggle','kaggle','competitions','download','-c','favorita-grocery-sales-forecasting','-p',$staging)
            } elseif (Get-Command uv -ErrorAction SilentlyContinue) {
                Invoke-Checked 'uv' @('tool','run','--from','kaggle','kaggle','competitions','download','-c','favorita-grocery-sales-forecasting','-p',$staging)
            } else {
                throw 'Kaggle CLI unavailable. Download the official competition ZIP in your browser and rerun with -Archive "path.zip".'
            }
        }
        Extract-RequestedFiles $zip
    }
    for ($i = 0; $i -lt $original.Count; $i++) {
        $sourceName = $original[$i]
        $target = Join-Path $raw $required[$i]
        if (Test-Path -LiteralPath $target) { continue }
        $source = Join-Path $staging $sourceName
        $compressed = "$source.7z"
        if (-not (Test-Path -LiteralPath $source) -and (Test-Path -LiteralPath $compressed)) {
            $entries = @(Invoke-Checked 'tar.exe' @('-tf', $compressed))
            if ($entries -notcontains $sourceName) {
                throw "Cannot extract $compressed. Extract the CSV manually into raw-data."
            }
            Invoke-Checked 'tar.exe' @('-xf',$compressed,'-C',$staging,$sourceName)
        }
        if (Test-Path -LiteralPath $source -PathType Leaf) {
            Move-Item -LiteralPath $source -Destination $target
        }
    }
}
$missing = @(Missing-Data)
if ($missing.Count -gt 0) {
    throw "Missing data: $($missing -join ', '). No Docker load was started."
}

if ($SkipBuild -or $ResumeSales) {
    Write-Host '[Docker] Reusing the existing running cluster'
} else {
    Write-Host '[Docker] Rebuild to include numpy and setuptools'
    Invoke-Checked 'docker' @('compose','up','-d','--build')
}
Invoke-Checked 'docker' @('compose','ps','-a')

$ready = $false
for ($attempt=1; $attempt -le 18; $attempt++) {
    try {
        Invoke-Checked 'docker' @('compose','exec','-T','trino','trino','--execute','SHOW SCHEMAS FROM delta')
        $ready = $true
        break
    } catch {
        Write-Host "Trino not ready (attempt $attempt of 18): $($_.Exception.Message)"
    }
    Start-Sleep -Seconds 10
}
if (-not $ready) { throw 'Trino/Metastore not ready. Check docker compose logs.' }

if ($ResumeSales) {
    Write-Host '[Resume] Skip Bronze, existing Silver dimensions and repeated fixture tests'
    Invoke-Checked 'docker' @('compose','exec','-T','master','bash','/opt/jobs/gold/run_smoke.sh',$Month,'--resume-sales')
} else {
    Write-Host '[Tests] Gold transformation tests on small fixtures'
    Invoke-Checked 'docker' @('compose','cp','tests/test_gold.py','master:/tmp/test_gold.py')
    Invoke-Checked 'docker' @('compose','exec','-T','-e','GOLD_JOBS_DIR=/opt/jobs','master','spark-submit','--master','local[2]','/tmp/test_gold.py')
    Invoke-Checked 'docker' @('compose','exec','-T','master','bash','/opt/jobs/gold/run_smoke.sh',$Month)
}

foreach ($table in @('visits_daily','sales_daily','promo_effect')) {
    $sql = "SELECT month, count(*) AS row_count FROM delta.gold.$table WHERE month = '$Month' GROUP BY month"
    Invoke-Checked 'docker' @('compose','exec','-T','trino','trino','--execute',$sql)
}
Write-Host "Done: Gold smoke test $Month"
