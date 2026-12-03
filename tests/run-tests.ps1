$ErrorActionPreference = 'Stop'
Add-Type -Path @(
    (Join-Path $PSScriptRoot '..\src\ServingMvp.cs'),
    (Join-Path $PSScriptRoot 'TestBackend.cs')
) `
    -ReferencedAssemblies @('System.dll', 'System.Core.dll', 'System.Runtime.Serialization.dll', 'System.Xml.dll')

function Assert-Equal($actual, $expected, $message) {
    if ($actual -ne $expected) {
        throw "$message (expected '$expected', got '$actual')"
    }
}

[TestBackend]::Reset()
$scheduler = [BatchScheduler]::new(8, 100, [TestBackend]::EchoDelegate())

try {
    $first = $scheduler.Submit('one')
    $second = $scheduler.Submit('two')
    $one = $first.GetAwaiter().GetResult()
    $two = $second.GetAwaiter().GetResult()
    Assert-Equal $one.BatchSize 2 'Concurrent prompts should share one batch'
    Assert-Equal $two.BatchSize 2 'Every result should report its batch size'
    Assert-Equal $one.Text 'answer:one' 'Prompt/result order should be preserved'
    $backendCalls = [TestBackend]::Calls
    Assert-Equal $backendCalls 1 'The backend should be called once for the batch'

    $metrics = $scheduler.GetMetrics()
    Assert-Equal $metrics.Requests 2 'Request metric should count submitted prompts'
    Assert-Equal $metrics.Batches 1 'Batch metric should count backend calls'

    $failureScheduler = [BatchScheduler]::new(1, 0, [TestBackend]::FailureDelegate())
    try {
        $failureObserved = $false
        try {
            $failureScheduler.Submit('failure').GetAwaiter().GetResult()
        } catch {
            $failureObserved = $_.Exception.Message -like '*backend failure*'
        }
        Assert-Equal $failureObserved $true 'Backend failures should reach the waiting request'
    } finally {
        $failureScheduler.Dispose()
    }

    $portProbe = [System.Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback, 0)
    $portProbe.Start()
    $port = $portProbe.LocalEndpoint.Port
    $portProbe.Stop()
    $serverScheduler = [BatchScheduler]::new(4, 5, [TestBackend]::HttpDelegate())
    $server = [ServingHttpServer]::new($serverScheduler, $port)
    try {
        $server.Start()
        Start-Sleep -Milliseconds 100
        $health = Invoke-RestMethod "http://localhost:$port/healthz"
        Assert-Equal $health.status 'ok' 'Health endpoint should respond'
        $generated = Invoke-RestMethod -Method Post -Uri "http://localhost:$port/generate" `
            -ContentType 'application/json' -Body '{"prompt":"http test"}'
        Assert-Equal $generated.text '[test] http test' 'HTTP endpoint should return backend output'
        $emptyStatus = 0
        try {
            Invoke-RestMethod -Method Post -Uri "http://localhost:$port/generate" `
                -ContentType 'application/json' -Body '{"prompt":" "}' | Out-Null
        } catch {
            $emptyStatus = [int]$_.Exception.Response.StatusCode
        }
        Assert-Equal $emptyStatus 400 'Empty prompts should be rejected'
    } finally {
        $server.Dispose()
        $serverScheduler.Dispose()
    }

    Write-Output 'All serving MVP tests passed.'
} finally {
    $scheduler.Dispose()
}
