# Re-apply read on the local SQL Server DATA directories and files.
# SQL Server can replace file ACLs when a database starts, so a startup
# task runs this after the engine is up. ASCII only.

# -User is who gets read access. The startup task runs as SYSTEM, so the
# default is the owner of this file, not the account it runs under.

param([string] $User = (Get-Acl -LiteralPath $PSCommandPath).Owner)
$ErrorActionPreference = "Stop"
$dirs = @(
    "C:\Program Files\Microsoft SQL Server\MSSQL16.MSSQLSERVER\MSSQL\DATA",
    "C:\Program Files\Microsoft SQL Server\MSSQL17.MSSQL2025\MSSQL\DATA"
)
$logDir = "C:\ProgramData\ce-stream"
$log = Join-Path $logDir "grant-ldf-read.log"
New-Item -ItemType Directory -Force -Path $logDir | Out-Null

function Write-GrantLog([string] $Message) {
    $line = "{0} {1}" -f (Get-Date -Format "yyyy-MM-dd HH:mm:ss"), $Message
    Add-Content -Path $log -Value $line -Encoding ascii
}

foreach ($dir in $dirs) {
    if (-not (Test-Path -LiteralPath $dir)) {
        Write-GrantLog "missing dir=$dir"
        continue
    }
    & icacls $dir /grant "${user}:(OI)(CI)RX" | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "icacls failed on $dir" }
    Write-GrantLog "granted dir=$dir"
    Get-ChildItem -LiteralPath $dir -File | ForEach-Object {
        & icacls $_.FullName /grant "${user}:RX" | Out-Null
        if ($LASTEXITCODE -ne 0) { throw "icacls failed on $($_.FullName)" }
        Write-GrantLog "granted file=$($_.FullName)"
    }
}
