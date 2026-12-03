# Set up the scheduled task that pushes the SI roster from this machine.
#
# 1. Creates a detached git worktree for the task at -Checkout. The push
#    script resets that checkout to origin/main on every run, so it must not
#    be a checkout you work in.
# 2. Registers a Windows scheduled task that runs scripts\push_short_interest.py
#    there on weekdays at -At (local time).
#
# The default 13:40 assumes this machine is on Pacific time: 40 minutes after
# the close and 35 minutes before the daily workflow's 22:15 UTC dispatch
# (14:15 PST, 15:15 PDT). The task runs only while you are logged on and does
# not wake the machine; a missed day falls back to the daily run's own fetch.
#
# Run again to update the task. Remove it with:
#   Unregister-ScheduledTask -TaskName "theme_dashboard SI roster push"

param(
    [string]$Checkout = (Join-Path $env:USERPROFILE "repos\theme_dashboard_si"),
    [string]$At = "13:40"
)

$ErrorActionPreference = "Stop"
$TaskName = "theme_dashboard SI roster push"
$Repo = Split-Path -Parent $PSScriptRoot

if (-not (Test-Path $Checkout)) {
    git -C $Repo fetch origin main
    if ($LASTEXITCODE) { throw "git fetch failed" }
    git -C $Repo worktree add --detach $Checkout origin/main
    if ($LASTEXITCODE) { throw "git worktree add failed" }
}

$Uv = (Get-Command uv -ErrorAction Stop).Source

$Action = New-ScheduledTaskAction -Execute $Uv `
    -Argument "run python scripts\push_short_interest.py" `
    -WorkingDirectory $Checkout
$Trigger = New-ScheduledTaskTrigger -Weekly `
    -DaysOfWeek Monday, Tuesday, Wednesday, Thursday, Friday -At $At
$Settings = New-ScheduledTaskSettingsSet `
    -ExecutionTimeLimit (New-TimeSpan -Minutes 30) `
    -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries `
    -MultipleInstances IgnoreNew

Register-ScheduledTask -TaskName $TaskName -Action $Action -Trigger $Trigger `
    -Settings $Settings -Description "Fetch the Finviz SI screen and push data/short_interest.json to main" `
    -Force | Out-Null

Write-Host "Task '$TaskName' runs weekdays at $At in $Checkout"
Write-Host "Log: $Checkout\scripts\local_runs\si_push.log"
