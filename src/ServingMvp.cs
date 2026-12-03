using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Net;
using System.Runtime.Serialization;
using System.Runtime.Serialization.Json;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

[DataContract]
public sealed class GenerationRequest
{
    [DataMember(Name = "prompt")]
    public string Prompt { get; set; }
}

[DataContract]
public sealed class GenerationResponse
{
    [DataMember(Name = "text")]
    public string Text { get; set; }

    [DataMember(Name = "batch_size")]
    public int BatchSize { get; set; }

    [DataMember(Name = "queue_wait_ms")]
    public double QueueWaitMs { get; set; }

    [DataMember(Name = "inference_ms")]
    public double InferenceMs { get; set; }
}

[DataContract]
public sealed class ErrorResponse
{
    [DataMember(Name = "error")]
    public string Error { get; set; }
}

[DataContract]
public sealed class HealthResponse
{
    [DataMember(Name = "status")]
    public string Status { get; set; }

    [DataMember(Name = "engine")]
    public string Engine { get; set; }
}

[DataContract]
public sealed class MetricsResponse
{
    [DataMember(Name = "requests")]
    public long Requests { get; set; }

    [DataMember(Name = "batches")]
    public long Batches { get; set; }

    [DataMember(Name = "max_batch_size")]
    public int MaxBatchSize { get; set; }

    [DataMember(Name = "avg_queue_wait_ms")]
    public double AverageQueueWaitMs { get; set; }

    [DataMember(Name = "avg_batch_inference_ms")]
    public double AverageBatchInferenceMs { get; set; }
}

public sealed class InferenceResult
{
    public string Text;
    public int BatchSize;
    public double QueueWaitMs;
    public double InferenceMs;
}

public sealed class BatchScheduler : IDisposable
{
    private sealed class WorkItem
    {
        public readonly string Prompt;
        public readonly long EnqueuedAt;
        public readonly TaskCompletionSource<InferenceResult> Completion;

        public WorkItem(string prompt)
        {
            Prompt = prompt;
            EnqueuedAt = Stopwatch.GetTimestamp();
            Completion = new TaskCompletionSource<InferenceResult>();
        }
    }

    private readonly BlockingCollection<WorkItem> _queue =
        new BlockingCollection<WorkItem>(new ConcurrentQueue<WorkItem>());
    private readonly Func<IList<string>, IList<string>> _infer;
    private readonly int _maxBatchSize;
    private readonly int _maxBatchWaitMs;
    private readonly object _stateLock = new object();
    private readonly Thread _worker;
    private bool _accepting = true;
    private long _requests;
    private long _batches;
    private long _queueWaitTicks;
    private long _batchInferenceTicks;
    private int _maxObservedBatchSize;

    public BatchScheduler(
        int maxBatchSize,
        int maxBatchWaitMs,
        Func<IList<string>, IList<string>> infer)
    {
        if (maxBatchSize < 1) throw new ArgumentOutOfRangeException("maxBatchSize");
        if (maxBatchWaitMs < 0) throw new ArgumentOutOfRangeException("maxBatchWaitMs");
        if (infer == null) throw new ArgumentNullException("infer");

        _maxBatchSize = maxBatchSize;
        _maxBatchWaitMs = maxBatchWaitMs;
        _infer = infer;
        _worker = new Thread(ProcessBatches);
        _worker.IsBackground = true;
        _worker.Name = "llm-batch-scheduler";
        _worker.Start();
    }

    public Task<InferenceResult> Submit(string prompt)
    {
        if (String.IsNullOrWhiteSpace(prompt))
            throw new ArgumentException("Prompt must not be empty.", "prompt");

        WorkItem item = new WorkItem(prompt);
        lock (_stateLock)
        {
            if (!_accepting) throw new InvalidOperationException("The scheduler is stopping.");
            _queue.Add(item);
            Interlocked.Increment(ref _requests);
        }
        return item.Completion.Task;
    }

    public MetricsResponse GetMetrics()
    {
        long requests = Interlocked.Read(ref _requests);
        long batches = Interlocked.Read(ref _batches);
        long queueTicks = Interlocked.Read(ref _queueWaitTicks);
        long inferenceTicks = Interlocked.Read(ref _batchInferenceTicks);

        return new MetricsResponse
        {
            Requests = requests,
            Batches = batches,
            MaxBatchSize = Volatile.Read(ref _maxObservedBatchSize),
            AverageQueueWaitMs = requests == 0 ? 0 : TicksToMilliseconds(queueTicks) / requests,
            AverageBatchInferenceMs = batches == 0 ? 0 : TicksToMilliseconds(inferenceTicks) / batches
        };
    }

    private void ProcessBatches()
    {
        while (true)
        {
            WorkItem first;
            try
            {
                first = _queue.Take();
            }
            catch (InvalidOperationException)
            {
                return;
            }

            List<WorkItem> batch = new List<WorkItem> { first };
            long deadline = Stopwatch.GetTimestamp() +
                (long)(_maxBatchWaitMs * (double)Stopwatch.Frequency / 1000.0);

            while (batch.Count < _maxBatchSize)
            {
                long remainingTicks = deadline - Stopwatch.GetTimestamp();
                if (remainingTicks <= 0) break;
                int remainingMs = (int)Math.Ceiling(remainingTicks * 1000.0 / Stopwatch.Frequency);
                WorkItem next;
                if (!_queue.TryTake(out next, remainingMs)) break;
                batch.Add(next);
            }

            ProcessBatch(batch);
        }
    }

    private void ProcessBatch(IList<WorkItem> batch)
    {
        long now = Stopwatch.GetTimestamp();
        List<string> prompts = new List<string>(batch.Count);
        foreach (WorkItem item in batch)
        {
            prompts.Add(item.Prompt);
            Interlocked.Add(ref _queueWaitTicks, now - item.EnqueuedAt);
        }

        Stopwatch timer = Stopwatch.StartNew();
        try
        {
            IList<string> outputs = _infer(prompts);
            timer.Stop();
            if (outputs == null || outputs.Count != batch.Count)
                throw new InvalidOperationException("Inference backend returned an unexpected number of outputs.");

            Interlocked.Increment(ref _batches);
            Interlocked.Add(ref _batchInferenceTicks, MillisecondsToTicks(timer.Elapsed.TotalMilliseconds));
            UpdateMaximum(batch.Count);

            for (int i = 0; i < batch.Count; i++)
            {
                batch[i].Completion.TrySetResult(new InferenceResult
                {
                    Text = outputs[i],
                    BatchSize = batch.Count,
                    QueueWaitMs = TicksToMilliseconds(now - batch[i].EnqueuedAt),
                    InferenceMs = timer.Elapsed.TotalMilliseconds
                });
            }
        }
        catch (Exception ex)
        {
            timer.Stop();
            foreach (WorkItem item in batch) item.Completion.TrySetException(ex);
        }
    }

    private void UpdateMaximum(int value)
    {
        int current;
        do
        {
            current = Volatile.Read(ref _maxObservedBatchSize);
            if (current >= value) return;
        }
        while (Interlocked.CompareExchange(ref _maxObservedBatchSize, value, current) != current);
    }

    private static long MillisecondsToTicks(double milliseconds)
    {
        return (long)(milliseconds * Stopwatch.Frequency / 1000.0);
    }

    private static double TicksToMilliseconds(long ticks)
    {
        return ticks * 1000.0 / Stopwatch.Frequency;
    }

    public void Dispose()
    {
        lock (_stateLock)
        {
            if (!_accepting) return;
            _accepting = false;
            _queue.CompleteAdding();
        }
        _worker.Join();
        _queue.Dispose();
    }
}

public sealed class ServingHttpServer : IDisposable
{
    private readonly HttpListener _listener = new HttpListener();
    private readonly BatchScheduler _scheduler;
    private Thread _listenerThread;

    public ServingHttpServer(BatchScheduler scheduler, int port)
    {
        _scheduler = scheduler;
        _listener.Prefixes.Add("http://localhost:" + port + "/");
    }

    public void Start()
    {
        _listener.Start();
        _listenerThread = new Thread(Listen);
        _listenerThread.IsBackground = true;
        _listenerThread.Name = "llm-http-listener";
        _listenerThread.Start();
    }

    private void Listen()
    {
        while (_listener.IsListening)
        {
            try
            {
                HttpListenerContext context = _listener.GetContext();
                ThreadPool.QueueUserWorkItem(delegate(object state)
                {
                    Handle((HttpListenerContext)state);
                }, context);
            }
            catch (HttpListenerException)
            {
                if (_listener.IsListening) throw;
                return;
            }
            catch (ObjectDisposedException)
            {
                return;
            }
        }
    }

    private void Handle(HttpListenerContext context)
    {
        try
        {
            string path = context.Request.Url.AbsolutePath;
            if (context.Request.HttpMethod == "GET" && path == "/healthz")
            {
                WriteJson(context.Response, 200, new HealthResponse { Status = "ok", Engine = "mock" });
            }
            else if (context.Request.HttpMethod == "GET" && path == "/metrics")
            {
                WriteJson(context.Response, 200, _scheduler.GetMetrics());
            }
            else if (context.Request.HttpMethod == "POST" && path == "/generate")
            {
                GenerationRequest request;
                try
                {
                    request = ReadRequest(context.Request);
                }
                catch (Exception ex)
                {
                    WriteJson(context.Response, 400, new ErrorResponse { Error = ex.Message });
                    return;
                }

                if (request == null || String.IsNullOrWhiteSpace(request.Prompt))
                {
                    WriteJson(context.Response, 400, new ErrorResponse { Error = "A non-empty prompt is required." });
                    return;
                }

                InferenceResult result = _scheduler.Submit(request.Prompt).GetAwaiter().GetResult();
                WriteJson(context.Response, 200, new GenerationResponse
                {
                    Text = result.Text,
                    BatchSize = result.BatchSize,
                    QueueWaitMs = Math.Round(result.QueueWaitMs, 3),
                    InferenceMs = Math.Round(result.InferenceMs, 3)
                });
            }
            else
            {
                WriteJson(context.Response, 404, new ErrorResponse { Error = "Not found." });
            }
        }
        catch (Exception ex)
        {
            try
            {
                WriteJson(context.Response, 500, new ErrorResponse { Error = ex.Message });
            }
            catch (ObjectDisposedException) { }
            catch (IOException) { }
        }
        finally
        {
            context.Response.Close();
        }
    }

    private static GenerationRequest ReadRequest(HttpListenerRequest request)
    {
        if (request.ContentLength64 > 1024 * 1024)
            throw new InvalidDataException("Request body must be no larger than 1 MB.");

        using (MemoryStream body = new MemoryStream())
        {
            byte[] buffer = new byte[4096];
            int total = 0;
            int read;
            while ((read = request.InputStream.Read(buffer, 0, buffer.Length)) > 0)
            {
                total += read;
                if (total > 1024 * 1024)
                    throw new InvalidDataException("Request body must be no larger than 1 MB.");
                body.Write(buffer, 0, read);
            }
            body.Position = 0;
            DataContractJsonSerializer serializer = new DataContractJsonSerializer(typeof(GenerationRequest));
            return (GenerationRequest)serializer.ReadObject(body);
        }
    }

    internal static void WriteJson(HttpListenerResponse response, int statusCode, object value)
    {
        DataContractJsonSerializer serializer = new DataContractJsonSerializer(value.GetType());
        using (MemoryStream body = new MemoryStream())
        {
            serializer.WriteObject(body, value);
            byte[] bytes = body.ToArray();
            response.StatusCode = statusCode;
            response.ContentType = "application/json; charset=utf-8";
            response.ContentLength64 = bytes.Length;
            response.OutputStream.Write(bytes, 0, bytes.Length);
        }
    }

    public void Dispose()
    {
        _listener.Stop();
        if (_listenerThread != null) _listenerThread.Join();
        _listener.Close();
    }
}

public static class ServingMvp
{
    private const int MockBatchDelayMs = 10;

    public static void RunServer(int port, int maxBatchSize, int maxBatchWaitMs)
    {
        if (port < 1 || port > 65535) throw new ArgumentOutOfRangeException("port");
        BatchScheduler scheduler = new BatchScheduler(maxBatchSize, maxBatchWaitMs, MockInfer);
        ServingHttpServer server = new ServingHttpServer(scheduler, port);
        ManualResetEvent stopped = new ManualResetEvent(false);
        try
        {
            Console.CancelKeyPress += delegate(object sender, ConsoleCancelEventArgs args)
            {
                args.Cancel = true;
                stopped.Set();
            };
            server.Start();
            Console.WriteLine("Mock LLM serving demo listening on http://localhost:" + port + "/");
            Console.WriteLine("Batch size: " + maxBatchSize + "; maximum queue wait: " + maxBatchWaitMs + " ms.");
            Console.WriteLine("Press Ctrl+C to stop.");
            stopped.WaitOne();
        }
        finally
        {
            server.Dispose();
            scheduler.Dispose();
            stopped.Dispose();
        }
    }

    public static void RunBenchmark(int port, int requestCount, int concurrency)
    {
        if (requestCount < 1) throw new ArgumentOutOfRangeException("requestCount");
        if (concurrency < 1) throw new ArgumentOutOfRangeException("concurrency");

        ConcurrentBag<double> latencies = new ConcurrentBag<double>();
        int nextRequest = -1;
        int failures = 0;
        int workers = Math.Min(concurrency, requestCount);
        Task[] tasks = new Task[workers];
        Stopwatch total = Stopwatch.StartNew();

        for (int worker = 0; worker < workers; worker++)
        {
            tasks[worker] = Task.Factory.StartNew(delegate
            {
                int index;
                while ((index = Interlocked.Increment(ref nextRequest)) < requestCount)
                {
                    Stopwatch timer = Stopwatch.StartNew();
                    try
                    {
                        HttpWebRequest request = (HttpWebRequest)WebRequest.Create(
                            "http://localhost:" + port + "/generate");
                        request.Method = "POST";
                        request.ContentType = "application/json";
                        byte[] payload = Encoding.UTF8.GetBytes(
                            "{\"prompt\":\"benchmark request " + index + "\"}");
                        request.ContentLength = payload.Length;
                        using (Stream stream = request.GetRequestStream())
                            stream.Write(payload, 0, payload.Length);
                        using (HttpWebResponse response = (HttpWebResponse)request.GetResponse())
                        using (StreamReader reader = new StreamReader(response.GetResponseStream()))
                            reader.ReadToEnd();
                        timer.Stop();
                        latencies.Add(timer.Elapsed.TotalMilliseconds);
                    }
                    catch (WebException)
                    {
                        Interlocked.Increment(ref failures);
                    }
                }
            }, TaskCreationOptions.LongRunning);
        }

        Task.WaitAll(tasks);
        total.Stop();
        List<double> sorted = new List<double>(latencies);
        sorted.Sort();
        Console.WriteLine("Requests: " + requestCount + "; concurrency: " + workers + "; failures: " + failures);
        Console.WriteLine("Throughput: " + (latencies.Count / total.Elapsed.TotalSeconds).ToString("F1") + " requests/s");
        Console.WriteLine("Client latency: p50 " + Percentile(sorted, 0.50).ToString("F1") +
            " ms; p95 " + Percentile(sorted, 0.95).ToString("F1") + " ms");
    }

    private static double Percentile(IList<double> sorted, double percentile)
    {
        if (sorted.Count == 0) return 0;
        int index = (int)Math.Ceiling(percentile * sorted.Count) - 1;
        return sorted[Math.Max(0, Math.Min(index, sorted.Count - 1))];
    }

    private static IList<string> MockInfer(IList<string> prompts)
    {
        Thread.Sleep(MockBatchDelayMs);
        List<string> results = new List<string>(prompts.Count);
        foreach (string prompt in prompts)
            results.Add("[mock] Response to: " + prompt);
        return results;
    }
}
