# LLM serving MVP

A small, dependency-free demo of the serving layer around an LLM: concurrent HTTP requests enter a micro-batch queue, and one worker processes batches up to a configurable size. The included backend is a deterministic mock, so the demo runs without a model, GPU, downloads, or API keys.

## Requirements

- Windows PowerShell 5.1
- .NET Framework C# compiler available to PowerShell's `Add-Type` (included on standard Windows installations)

No NuGet or PowerShell modules are required.

## Run the demo

In one PowerShell window:

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\run.ps1 `
  -Mode server -Port 8080 -MaxBatchSize 8 -MaxBatchWaitMs 10
```

In another:

```powershell
Invoke-RestMethod http://localhost:8080/healthz
Invoke-RestMethod -Method Post -Uri http://localhost:8080/generate `
  -ContentType 'application/json' -Body '{"prompt":"Explain continuous batching"}'
Invoke-RestMethod http://localhost:8080/metrics
```

`POST /generate` accepts `{"prompt":"..."}` and returns generated mock text plus the observed batch size, queue wait, and simulated inference time. Concurrent callers may share a batch; isolated sequential calls naturally produce batches of one. Press Ctrl+C in the server window to stop it.

## Measure it

With the server running, use a separate window:

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\run.ps1 `
  -Mode benchmark -Port 8080 -Requests 200 -Concurrency 32
```

The benchmark sends requests to the running server and reports client-observed throughput, p50/p95 latency, and failures. To compare batching settings, restart the server with different `-MaxBatchSize` / `-MaxBatchWaitMs` values and rerun the benchmark. Results depend on the machine and concurrency. The mock backend sleeps for a fixed 10 ms **per batch**, not per prompt, to make the batching effect observable. This is a queue/scheduling demonstration, not a model-performance benchmark.

One sample run in this Windows PowerShell 5.1 environment: server configured with batch size 8 and a 20 ms wait; 60 requests at concurrency 16 completed with 0 failures, 177.1 requests/s, p50 79.0 ms, and p95 145.3 ms. `/metrics` reported 9 batches (maximum batch size 8), 6.44 ms average queue wait, and 16.10 ms average simulated batch inference time. This is one local mock run, not a hardware or model performance claim; rerun the commands above to measure your environment.

## Architecture and scope

`run.ps1` compiles `src\ServingMvp.cs` using PowerShell `Add-Type` and starts either the HTTP server or benchmark client. The HTTP listener dispatches requests concurrently; `BatchScheduler` gathers requests up to the configured batch size or wait deadline, then calls the inference function once per batch. `/metrics` exposes request/batch counts, maximum observed batch size, average queue wait, and average simulated batch time.

**Implemented:** concurrent request handling, timed micro-batching, a CPU-only mock backend, health and metrics endpoints, and a repeatable HTTP benchmark.

**Not implemented:** real tokenization/model inference, continuous token-level batching, quantization, GPU execution, distributed serving, or load balancing. Those require a model/runtime and appropriate hardware. A next step is to replace the mock delegate with a real batched inference backend while preserving the scheduler interface, then benchmark on target hardware before adding quantization or multi-GPU scheduling.

Run the focused checks with:

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\tests\run-tests.ps1
```
