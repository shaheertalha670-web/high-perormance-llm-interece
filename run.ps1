param(
    [ValidateSet('server', 'benchmark')]
    [string] $Mode = 'server',
    [int] $Port = 8080,
    [int] $MaxBatchSize = 8,
    [int] $MaxBatchWaitMs = 10,
    [int] $Requests = 200,
    [int] $Concurrency = 32
)

$ErrorActionPreference = 'Stop'
$source = Join-Path $PSScriptRoot 'src\ServingMvp.cs'
Add-Type -Path $source -ReferencedAssemblies @(
    'System.dll',
    'System.Core.dll',
    'System.Runtime.Serialization.dll',
    'System.Xml.dll'
)

if ($Mode -eq 'server') {
    [ServingMvp]::RunServer($Port, $MaxBatchSize, $MaxBatchWaitMs)
} else {
    [ServingMvp]::RunBenchmark($Port, $Requests, $Concurrency)
}
