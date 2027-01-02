# Spike: offline, on the images of win-log-capture.ps1. Is a torn block or a
# missing block ever taken for good?
param([Parameter(Mandatory = $true)][string] $Dir, [Parameter(Mandatory = $true)][ValidateSet("2022", "2025")][string] $Instance, [int] $PerBlock = 40)
$ErrorActionPreference = "Stop"; . "$PSScriptRoot\win-log-lib.ps1"
$img = @{}; 1..6 | ForEach-Object { $img[$_] = [IO.File]::ReadAllBytes("$Dir\log-$Instance-$_.bin") }
foreach ($o in 5, 4, 3, 2) { "$Instance older content from image ${o}: " + [LogCheck]::Tear($img[6], $img[$o], $o, $PerBlock) }
"$Instance zeros: " + [LogCheck]::Tear($img[6], $null, 9, $PerBlock)
"$Instance " + [LogCheck]::Hole($img[6], 1, 200)
