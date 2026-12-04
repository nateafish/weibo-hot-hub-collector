[CmdletBinding()]
param(
    [Parameter(Mandatory, Position = 0)]
    [ValidateSet('InstallTasks', 'InstallUploadTask', 'InstallHealthTask', 'InstallSiteTasks', 'InstallSiteRefreshTask', 'InstallMirrorTask', 'InstallWatchdogTask', 'InstallEnrichmentTasks',
        'OpenChrome', 'StartChromeAtLogon', 'Smoke', 'SmokePosts', 'Collect', 'ScheduledCollect', 'ScheduledUpload',
        'RetryUpload', 'RetryPages', 'Status', 'WindowsPrimary', 'CloudFirst', 'CloudAndWindows',
        'BenchmarkNextHour', 'SetPages', 'CheckLogin', 'ScheduledLoginCheck', 'ServeSite', 'RefreshSite', 'MirrorArchive', 'Watchdog',
        'OpenAiChrome', 'StartAiChromeAtLogon', 'ScheduledEnrichment', 'SmokeEnrichment', 'CheckEnrichmentLogin', 'ScheduledAiLoginCheck', 'InstallPostResilience',
        'InstallReferenceMaintenanceTask', 'MaintainReferences', 'ScheduledReferenceMaintenance',
        'InstallConnectivityBackupTask', 'RunConnectivityBackup')]
    [string]$Command,
    [int]$MaxTopics = 4,
    [int]$PagesPerTopic = 8,
    [switch]$DeferUpload
)

$ErrorActionPreference = 'Stop'
$repo = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$state = Join-Path (Split-Path -Parent $repo) 'weibo-local-state'
$python = Join-Path $state 'venv\Scripts\python.exe'
$chrome = Join-Path $env:ProgramFiles 'Google\Chrome\Application\chrome.exe'
$collectorTask = 'Weibo Hot Hub - Windows Collection'
$chromeTask = 'Weibo Hot Hub - Dedicated Chrome'
$uploadTask = 'Weibo Hot Hub - Upload Queue'
$referenceTask = 'Weibo Hot Hub - Reference Maintenance'
$connectivityTask = 'Weibo Hot Hub - Connectivity Backup'
$healthTask = 'Weibo Hot Hub - Daily Login Check'
$siteTask = 'Weibo Hot Hub - Local Website'
$siteRefreshTask = 'Weibo Hot Hub - Local Website Refresh'
$mirrorTask = 'Weibo Hot Hub - Archive Mirror'
$watchdogTask = 'Weibo Hot Hub - Hourly Watchdog'
$enrichmentTask = 'Weibo Hot Hub - Windows Enrichment'
$aiChromeTask = 'Weibo Hot Hub - AI Chrome'
$aiHealthTask = 'Weibo Hot Hub - AI Daily Login Check'
$legacyTask = 'Weibo Hot Hub - Hourly Archive Maintenance'
$primaryMarker = Join-Path $state 'windows-primary'
$splitMarker = Join-Path $state 'cloud-and-windows'
$gh = Join-Path $env:LOCALAPPDATA 'Programs\GitHub CLI\gh.exe'

function Get-SchedulerFolder {
    $service = New-Object -ComObject 'Schedule.Service'
    $service.Connect()
    return $service.GetFolder('\')
}

if ($Command -in 'InstallTasks', 'InstallUploadTask', 'InstallHealthTask', 'InstallSiteTasks', 'InstallSiteRefreshTask', 'InstallMirrorTask',
        'InstallWatchdogTask', 'InstallEnrichmentTasks', 'InstallPostResilience', 'InstallReferenceMaintenanceTask',
        'InstallConnectivityBackupTask') {
    if (!(Test-Path -LiteralPath $python -PathType Leaf) -or !(Test-Path -LiteralPath $chrome -PathType Leaf)) {
        throw 'The installed Python environment or Google Chrome was not found.'
    }
    $identity = [System.Security.Principal.WindowsIdentity]::GetCurrent().Name
    $service = New-Object -ComObject 'Schedule.Service'
    $service.Connect()
    $folder = $service.GetFolder('\')
    $powershell = Join-Path $env:SystemRoot 'System32\WindowsPowerShell\v1.0\powershell.exe'
    $beijing = [DateTimeOffset]::UtcNow.ToOffset([TimeSpan]::FromHours(8))
    $nextHour = $beijing.AddHours(1).DateTime
    $first = [DateTimeOffset]::new(
        $nextHour.Date.AddHours($nextHour.Hour), [TimeSpan]::FromHours(8)
    )
    $uploadStart = $first.AddMinutes(5)
    while ($uploadStart.AddMinutes(-10) -gt $beijing) {
        $uploadStart = $uploadStart.AddMinutes(-10)
    }

    $items = @(
        @{ Name = $uploadTask; Mode = 'ScheduledUpload'; Trigger = 1; Limit = 'PT25M';
            Start = $uploadStart; Interval = 'PT10M'; Restart = 'PT2M' }
    )
    if ($Command -eq 'InstallHealthTask') {
        $morning = [DateTimeOffset]::new($beijing.Date.AddHours(9).AddMinutes(40), [TimeSpan]::FromHours(8))
        if ($morning -le $beijing) { $morning = $morning.AddDays(1) }
        $items = @(@{ Name = $healthTask; Mode = 'ScheduledLoginCheck'; Trigger = 2; Limit = 'PT5M'; Start = $morning })
    }
    if ($Command -in 'InstallSiteTasks', 'InstallSiteRefreshTask', 'InstallMirrorTask') {
        $start = $first.AddMinutes(-25)
        while ($start.AddMinutes(-20) -gt $beijing) { $start = $start.AddMinutes(-20) }
        if ($start -le $beijing) { $start = $start.AddMinutes(20) }
        if ($Command -eq 'InstallMirrorTask') {
            $items = @(@{ Name = $mirrorTask; Mode = 'MirrorArchive'; Trigger = 1; Limit = 'PT20M';
                    Start = $start; Interval = 'PT20M'; Restart = 'PT2M' })
        } else {
            $items = @(@{ Name = $siteRefreshTask; Mode = 'RefreshSite'; Trigger = 1; Limit = 'PT25M';
                    Start = $start; Interval = 'PT20M'; Restart = 'PT2M' })
            if ($Command -eq 'InstallSiteTasks') {
                $items += @{ Name = $siteTask; Mode = 'ServeSite'; Trigger = 9; Limit = 'PT0S'; Restart = 'PT1M' }
            }
        }
    }
    if ($Command -eq 'InstallWatchdogTask') {
        $start = $first.AddMinutes(-10)
        if ($start -le $beijing) { $start = $start.AddHours(1) }
        $items = @(@{ Name = $watchdogTask; Mode = 'Watchdog'; Trigger = 1; Limit = 'PT8M'; Start = $start; Interval = 'PT1H'; Wake = $true })
    }
    if ($Command -eq 'InstallEnrichmentTasks') {
        $morning = [DateTimeOffset]::new($beijing.Date.AddHours(9).AddMinutes(42), [TimeSpan]::FromHours(8))
        if ($morning -le $beijing) { $morning = $morning.AddDays(1) }
        $items = @(
            @{ Name = $enrichmentTask; Mode = 'ScheduledEnrichment'; Trigger = 1; Limit = 'PT45M'; Start = $first; Interval = 'PT1H'; Restart = 'PT5M'; Wake = $true; RecoverOnLogon = $true },
            @{ Name = $aiChromeTask; Mode = 'StartAiChromeAtLogon'; Trigger = 9; Limit = 'PT5M'; Restart = 'PT2M' },
            @{ Name = $aiHealthTask; Mode = 'ScheduledAiLoginCheck'; Trigger = 2; Limit = 'PT5M'; Start = $morning }
        )
    }
    if ($Command -eq 'InstallTasks') {
        $items += @(
            @{ Name = $chromeTask; Mode = 'StartChromeAtLogon'; Trigger = 9; Limit = 'PT5M' },
            @{ Name = $collectorTask; Mode = 'ScheduledCollect'; Trigger = 1; Limit = 'PT2H'; Start = $first; Interval = 'PT1H' }
        )
    }
    if ($Command -eq 'InstallPostResilience') {
        $items = @(@{ Name = $collectorTask; Mode = 'ScheduledCollect'; Trigger = 1; Limit = 'PT2H'; Start = $first;
                Interval = 'PT1H'; Restart = 'PT5M'; Wake = $true; RecoverOnLogon = $true })
    }
    if ($Command -in 'InstallTasks', 'InstallReferenceMaintenanceTask') {
        $starts = foreach ($minute in @(30, 40, 50)) {
            $start = $first.AddHours(-1).AddMinutes($minute)
            if ($start -le $beijing) { $start = $start.AddHours(1) }
            $start
        }
        $referenceItem = @{
            Name = $referenceTask; Mode = 'ScheduledReferenceMaintenance'; Trigger = 1
            Limit = 'PT35M'; Starts = $starts; Interval = 'PT1H'; Wake = $true; Restart = 'PT3M'
        }
        if ($Command -eq 'InstallReferenceMaintenanceTask') { $items = @($referenceItem) }
        else { $items += $referenceItem }
    }
    if ($Command -eq 'InstallConnectivityBackupTask') {
        $items = @(@{ Name = $connectivityTask; Mode = 'RunConnectivityBackup'; Trigger = 9;
                Limit = 'PT0S'; Restart = 'PT2M' })
    }
    foreach ($item in $items) {
        $definition = $service.NewTask(0)
        $definition.RegistrationInfo.Description = 'Weibo Hot Hub local collection using the signed-in Windows session.'
        $definition.Principal.UserId = $identity
        $definition.Principal.LogonType = 3
        $definition.Principal.RunLevel = 0
        $definition.Settings.MultipleInstances = 2
        $definition.Settings.StartWhenAvailable = $true
        $definition.Settings.DisallowStartIfOnBatteries = $false
        $definition.Settings.StopIfGoingOnBatteries = $false
        $definition.Settings.ExecutionTimeLimit = $item.Limit
        $definition.Settings.RunOnlyIfNetworkAvailable = $false
        $definition.Settings.WakeToRun = [bool]$item.Wake

        if ($item.Starts) {
            foreach ($start in $item.Starts) {
                $trigger = $definition.Triggers.Create(1)
                $trigger.StartBoundary = $start.ToString('yyyy-MM-ddTHH:mm:sszzz')
                $trigger.Repetition.Interval = $item.Interval
            }
        } else {
            $trigger = $definition.Triggers.Create($item.Trigger)
            if ($item.Trigger -eq 9) {
                $trigger.UserId = $identity
            } else {
                $trigger.StartBoundary = $item.Start.ToString('yyyy-MM-ddTHH:mm:sszzz')
                if ($item.Trigger -eq 2) {
                    $trigger.DaysInterval = 1
                    $item.Restart = 'PT1H'
                } else {
                    $trigger.Repetition.Interval = $item.Interval
                }
            }
        }
        if ($item.Restart) {
            $definition.Settings.RestartCount = 3
            $definition.Settings.RestartInterval = $item.Restart
        }
        if ($item.RecoverOnLogon) {
            $recovery = $definition.Triggers.Create(9)
            $recovery.UserId = $identity
            $recovery.Delay = 'PT1M'
        }
        $action = $definition.Actions.Create(0)
        $action.Path = $powershell
        $action.Arguments = '-NoProfile -NonInteractive -WindowStyle Hidden -ExecutionPolicy Bypass -File "{0}" {1}' -f $PSCommandPath, $item.Mode
        $action.WorkingDirectory = $repo
        $task = $folder.RegisterTaskDefinition($item.Name, $definition, 6, $identity, $null, 3, $null)
        [pscustomobject]@{ Task = $task.Name; Enabled = $task.Enabled; NextRun = $task.NextRunTime }
    }
    if ($Command -in 'InstallTasks', 'InstallReferenceMaintenanceTask') {
        Set-Content -LiteralPath (Join-Path $state 'reference-maintenance-task') -Value 'enabled' -NoNewline -Encoding utf8
    }
    exit 0
}

if ($Command -eq 'Status') {
    if (Test-Path -LiteralPath $splitMarker) { Write-Host 'Mode: Cloud enrichment and Windows posts' }
    elseif (Test-Path -LiteralPath $primaryMarker) { Write-Host 'Mode: Windows primary' }
    else { Write-Host 'Mode: trial with existing cloud scheduling' }
    $pagesFile = Join-Path $state 'pages-per-topic'
    $benchmarkFile = Join-Path $state 'benchmark-hour'
    if (Test-Path -LiteralPath $pagesFile) { Write-Host "Pages per topic: $(Get-Content -LiteralPath $pagesFile)" }
    if (Test-Path -LiteralPath $benchmarkFile) { Write-Host "Benchmark hour: $(Get-Content -LiteralPath $benchmarkFile)" }
    try {
        $folder = Get-SchedulerFolder
        foreach ($name in @($collectorTask, $enrichmentTask, $uploadTask, $chromeTask, $aiChromeTask, $healthTask,
                $aiHealthTask, $siteTask, $siteRefreshTask, $mirrorTask, $watchdogTask, $legacyTask)) {
            try {
                $task = $folder.GetTask($name)
                [pscustomobject]@{
                    Task = $task.Name
                    Enabled = $task.Enabled
                    State = $task.State
                    LastRun = $task.LastRunTime
                    LastResult = $task.LastTaskResult
                    NextRun = $task.NextRunTime
                } | Format-List | Out-Host
            } catch {
                Write-Host "Task unavailable: $name"
            }
        }
    } catch {
        Write-Host 'Task Scheduler status is unavailable.'
    }
}

if ($Command -eq 'SetPages') {
    if ($PagesPerTopic -lt 1) { throw 'PagesPerTopic must be positive.' }
    Set-Content -LiteralPath (Join-Path $state 'pages-per-topic') -Value $PagesPerTopic -Encoding ASCII
    exit 0
}

if ($Command -eq 'BenchmarkNextHour') {
    $next = [DateTimeOffset]::UtcNow.ToOffset([TimeSpan]::FromHours(8)).AddHours(1)
    $key = $next.ToString('yyyy/MM/dd/HH', [System.Globalization.CultureInfo]::InvariantCulture)
    Set-Content -LiteralPath (Join-Path $state 'benchmark-hour') -Value $key -Encoding ASCII
    Write-Host "Benchmark scheduled for Beijing hour $key"
    exit 0
}

if ($Command -in 'WindowsPrimary', 'CloudFirst', 'CloudAndWindows') {
    $mode = switch ($Command) {
        'WindowsPrimary' { 'windows-primary' }
        'CloudAndWindows' { 'cloud-and-windows' }
        'CloudFirst' { 'cloud-first' }
    }
    $env:GH_PROMPT_DISABLED = '1'
    Remove-Item Env:GH_TOKEN, Env:GITHUB_TOKEN -ErrorAction SilentlyContinue
    & $gh variable set WEIBO_ARCHIVE_MODE --body $mode --repo nateafish/weibo-hot-hub
    if ($LASTEXITCODE) { exit $LASTEXITCODE }
    if ($Command -ne 'WindowsPrimary' -and (Test-Path -LiteralPath $primaryMarker)) {
        Remove-Item -LiteralPath $primaryMarker
    }
    if ($Command -ne 'CloudAndWindows' -and (Test-Path -LiteralPath $splitMarker)) {
        Remove-Item -LiteralPath $splitMarker
    }
    if ($Command -ne 'CloudFirst') {
        $marker = if ($Command -eq 'CloudAndWindows') { $splitMarker } else { $primaryMarker }
        New-Item -ItemType File -Path $marker -Force | Out-Null
        try {
            $old = (Get-SchedulerFolder).GetTask($legacyTask)
            $old.Enabled = $false
        } catch {
            Write-Warning 'Check the legacy cloud dispatch task in Task Scheduler.'
        }
    }
    exit 0
}

$arguments = @('-m', 'weibo_hot_hub.windows_collector')
switch ($Command) {
    'OpenChrome' { $arguments += 'open-chrome' }
    'StartChromeAtLogon' { $arguments += 'open-chrome', '--background' }
    'Smoke' { $arguments += 'smoke', '--max-topics', $MaxTopics }
    'SmokePosts' { $arguments += 'smoke', '--posts-only', '--max-topics', $MaxTopics }
    'Collect' {
        $arguments += 'collect'
        if ($DeferUpload) { $arguments += '--defer-upload' }
    }
    'ScheduledCollect' { $arguments += 'collect', '--trigger', 'scheduled' }
    'ScheduledUpload' { $arguments += 'retry-upload', '--trigger', 'scheduled' }
    'RetryUpload' { $arguments += 'retry-upload' }
    'RetryPages' { $arguments += 'retry-pages' }
    'MaintainReferences' { $arguments += 'maintain-references' }
    'ScheduledReferenceMaintenance' { $arguments += 'maintain-references', '--trigger', 'scheduled' }
    'Status' { $arguments += 'status' }
}

$env:PYTHONPATH = Join-Path $repo 'src'
$env:PYTHONUTF8 = '1'
$gitBin = Join-Path $env:ProgramFiles 'Git\cmd'
$ghBin = Join-Path $env:LOCALAPPDATA 'Programs\GitHub CLI'
$env:PATH = "$gitBin;$ghBin;$env:PATH"
if ($Command -eq 'RunConnectivityBackup') {
    & $python -m weibo_hot_hub.windows_network --state $state
    exit $LASTEXITCODE
}
$connectivityState = Join-Path $state 'clash-backup-proxy.json'
if (Test-Path -LiteralPath $connectivityState -PathType Leaf) {
    try {
        $backup = Get-Content -LiteralPath $connectivityState -Raw | ConvertFrom-Json
        $env:WEIBO_CONNECTIVITY_PROXY = $backup.url
        $env:WEIBO_NETWORK_STATE = $state
    } catch { }
}
if ($Command -in 'OpenAiChrome', 'StartAiChromeAtLogon') {
    $aiArguments = @('-m', 'weibo_hot_hub.windows_collector', 'open-chrome', '--state',
        (Join-Path $state 'enrichment-session'), '--chrome', $chrome, '--pc-only')
    if ($Command -eq 'StartAiChromeAtLogon') { $aiArguments += '--background' }
    & $python @aiArguments
    exit $LASTEXITCODE
}
if ($Command -in 'CheckLogin', 'ScheduledLoginCheck', 'CheckEnrichmentLogin', 'ScheduledAiLoginCheck') {
    $healthArguments = @('-m', 'weibo_hot_hub.windows_cookie_health', '--state', $state, '--chrome', $chrome)
    if ($Command -in 'CheckLogin', 'CheckEnrichmentLogin') { $healthArguments += '--force' }
    if ($Command -in 'CheckEnrichmentLogin', 'ScheduledAiLoginCheck') { $healthArguments += '--enrichment' }
    & $python @healthArguments
    exit $LASTEXITCODE
}
if ($Command -in 'ScheduledEnrichment', 'SmokeEnrichment') {
    $enrichmentArguments = @('-m', 'weibo_hot_hub.windows_enrichment', '--state', $state, '--repo', $repo, '--chrome', $chrome)
    if ($Command -eq 'SmokeEnrichment') { $enrichmentArguments += '--smoke-topics', $MaxTopics }
    & $python @enrichmentArguments
    exit $LASTEXITCODE
}
if ($Command -in 'ServeSite', 'RefreshSite') {
    $mode = if ($Command -eq 'ServeSite') { 'serve' } else { 'refresh' }
    & $python -m weibo_hot_hub.windows_site $mode --state $state
    exit $LASTEXITCODE
}
if ($Command -eq 'MirrorArchive') {
    & $python -m weibo_hot_hub.windows_mirror --state $state
    exit $LASTEXITCODE
}
if ($Command -eq 'Watchdog') {
    $taskTiming = @{}
    try {
        $folder = Get-SchedulerFolder
        foreach ($worker in @(
            @{ Role = 'posts'; Name = $collectorTask },
            @{ Role = 'enrichment'; Name = $enrichmentTask }
        )) {
            $registered = $folder.GetTask($worker.Name)
            $lastRun = [datetimeoffset][datetime]$registered.LastRunTime
            $taskTiming[$worker.Role] = @{
                last_run_at = $lastRun.ToString('yyyy-MM-ddTHH:mm:sszzz')
                last_result = $registered.LastTaskResult
                missed_runs = $registered.NumberOfMissedRuns
            }
        }
    } catch {
        Write-Warning 'Task Scheduler timing could not be read.'
    }
    $env:WEIBO_WATCHDOG_TASK_TIMING = ($taskTiming | ConvertTo-Json -Depth 3 -Compress)
    & $python -m weibo_hot_hub.windows_watchdog --state $state --repo $repo
    exit $LASTEXITCODE
}
$arguments += '--state', $state, '--repo', $repo, '--chrome', $chrome
& $python @arguments
$result = $LASTEXITCODE
if ($Command -in 'ScheduledCollect', 'ScheduledUpload', 'RetryUpload', 'MaintainReferences', 'ScheduledReferenceMaintenance') {
    & $python -m weibo_hot_hub.windows_report --state $state
}
exit $result
