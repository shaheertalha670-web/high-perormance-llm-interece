# Interview notes: LLM serving MVP

## Problem

LLM generation is expensive, and GPU utilization can suffer when requests arrive one at a time. This demo isolates one serving-layer idea that can be shown and measured in a day: hold concurrent requests briefly, combine them into a batch, and dispatch the batch together.

## Design

- A concurrent HTTP listener keeps request acceptance separate from generation.
- Each request becomes a work item with a completion task. A single scheduler worker collects items until it reaches the batch limit or the maximum wait deadline.
- The backend is injected as a batch function. The demo uses a deterministic mock that sleeps 10 ms per batch; it has no model or hardware dependency.
- `/healthz` provides a simple readiness check, `/metrics` reports basic scheduler counters, and the benchmark client reports end-to-end latency and throughput.

## Trade-offs and limitations

- The short batching window can improve batch utilization at the cost of queueing latency. Tune it against the actual arrival pattern and latency SLO.
- One worker and one in-process queue make the demo simple, but cap parallelism and provide no durability or backpressure policy.
- This is request-level batching, not continuous token-level batching. Real LLM serving must account for variable prompt and generation lengths, KV-cache memory, cancellation, and streaming.
- The mock has fixed per-batch cost and does not model tokenization, GPU kernels, model quality, or memory pressure. Its results validate queue behavior only.
- Quantization, multi-GPU/distributed execution, and load balancing are future work, not features of this MVP.

## Likely questions

**Why batch requests instead of launching one inference per request?**  
Batching can amortize dispatch overhead and improve accelerator utilization. A bounded waiting window prevents low traffic from waiting indefinitely, while a maximum batch size constrains queue growth.

**What is the latency/throughput trade-off?**  
Increasing the batching window can increase average batch size and throughput under load, but increases queue wait, especially for early arrivals. The maximum batch size bounds work dispatched in one call, not the pending queue; a production service also needs queue capacity and an explicit admission/backpressure policy. Measure p50/p95 and throughput under representative concurrency rather than optimizing a single number.

**Why no GPU or quantization?**  
There is no model/runtime or GPU setup in the repository or environment. Claiming those would be misleading. The batch backend seam is where an actual inference engine can be integrated and benchmarked.

**What would you build next?**  
Integrate a real batched model backend, add bounded queue/backpressure and request cancellation, report token-level latency and memory utilization, then evaluate quantization and multi-GPU deployment against quality and throughput targets.

**How do you know batching happened?**  
The response includes its observed batch size, and `/metrics` reports total batches and maximum observed batch size. The included tests submit concurrent work and assert it is handled in a shared batch.
