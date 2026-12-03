using System;
using System.Collections.Generic;
using System.Threading;

public static class TestBackend
{
    private static int _calls;

    public static int Calls
    {
        get { return Volatile.Read(ref _calls); }
    }

    public static void Reset()
    {
        Interlocked.Exchange(ref _calls, 0);
    }

    public static Func<IList<string>, IList<string>> EchoDelegate()
    {
        return Echo;
    }

    public static Func<IList<string>, IList<string>> HttpDelegate()
    {
        return HttpEcho;
    }

    public static Func<IList<string>, IList<string>> FailureDelegate()
    {
        return Fail;
    }

    private static IList<string> Echo(IList<string> prompts)
    {
        Interlocked.Increment(ref _calls);
        List<string> results = new List<string>();
        foreach (string prompt in prompts) results.Add("answer:" + prompt);
        return results;
    }

    private static IList<string> HttpEcho(IList<string> prompts)
    {
        List<string> results = new List<string>();
        foreach (string prompt in prompts) results.Add("[test] " + prompt);
        return results;
    }

    private static IList<string> Fail(IList<string> prompts)
    {
        throw new InvalidOperationException("backend failure");
    }
}
