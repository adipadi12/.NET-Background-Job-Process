using System.Text.Json;
using TaskForge;

namespace TaskForge.Tests;

public sealed class LifecycleTests
{
    [Fact]
    public void JobRejectsInvalidTransitionsAndStartsANewDeliveryOnRetry()
    {
        var now = DateTimeOffset.UtcNow;
        var job = NewJob();
        Assert.Throws<InvalidOperationException>(() => job.Move(JobState.Completed, now, "Invalid."));
        job.Move(JobState.Queued, now, "Queued.");
        var first = job.Delivery;
        job.Move(JobState.Running, now, "Running.", "worker");
        RetryPolicy.Fail(job, now, "Transient.");
        Assert.Equal(JobState.Retrying, job.State);
        Assert.InRange(job.DueAt - now, TimeSpan.FromMilliseconds(500), TimeSpan.FromSeconds(1));
        job.Move(JobState.Queued, now, "Queued.");
        Assert.NotEqual(first, job.Delivery);
        job.Move(JobState.Running, now, "Running.", "worker");
        RetryPolicy.Fail(job, now, "Transient.");
        Assert.Equal(JobState.DeadLettered, job.State);
        Assert.Equal(2, job.Attempts);
        job.Move(JobState.Retrying, now, "Retry requested.");
        Assert.Equal(0, job.CycleAttempts);
        Assert.Equal(2, job.Attempts);
        Assert.Null(job.FinishedAt);
    }

    [Theory]
    [InlineData(1, 0, 500)]
    [InlineData(3, 1, 4000)]
    [InlineData(10, 1, 60000)]
    public void BackoffDoublesAndCaps(int attempt, double jitter, double milliseconds)
        => Assert.Equal(milliseconds, RetryPolicy.Delay(attempt, jitter).TotalMilliseconds);

    [Fact]
    public void RunningCancellationTakesPrecedenceOverFailure()
    {
        var job = NewJob();
        var now = DateTimeOffset.UtcNow;
        job.Move(JobState.Queued, now, "Queued.");
        job.Move(JobState.Running, now, "Running.", "worker");
        job.Cancel(now);
        job.Cancel(now);
        Assert.Single(job.Events, item => item.Message == "Cancellation requested.");
        RetryPolicy.Fail(job, now, "Timed out.");
        Assert.Equal(JobState.Cancelled, job.State);
        Assert.Null(job.Error);
    }

    [Theory]
    [InlineData("checksum", """{"base64":"YWJj"}""", "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad")]
    [InlineData("csv", """{"csv":"amount\n2\n3.5"}""", "\"total\":5.5")]
    [InlineData("report", """{"title":"Sales","values":[1,5]}""", "\"average\":3")]
    [InlineData("cpu", """{"iterations":10}""", "\"iterations\":10")]
    public void HandlersProduceDeterministicResults(string type, string json, string expected)
    {
        using var input = JsonDocument.Parse(json);
        JobHandlers.Validate(type, input.RootElement);
        var result = JobHandlers.Run(type, json, CancellationToken.None);
        Assert.Contains(expected, result);
        Assert.Equal(result, JobHandlers.Run(type, json, CancellationToken.None));
    }

    [Fact]
    public void ImageResizingPreservesAspectRatio()
    {
        using var bitmap = new SkiaSharp.SKBitmap(20, 10);
        bitmap.Erase(SkiaSharp.SKColors.Green);
        using var image = bitmap.Encode(SkiaSharp.SKEncodedImageFormat.Png, 100);
        var json = JsonSerializer.Serialize(new { base64 = Convert.ToBase64String(image.AsSpan()), width = 10, height = 10 });
        using var output = JsonDocument.Parse(JobHandlers.Run("image-resize", json, CancellationToken.None));
        Assert.Equal(10, output.RootElement.GetProperty("width").GetInt32());
        Assert.Equal(5, output.RootElement.GetProperty("height").GetInt32());
        Assert.Equal("image/jpeg", output.RootElement.GetProperty("contentType").GetString());
    }

    private static Job NewJob() => new() { Type = "cpu", Payload = "{}", Fingerprint = "", MaxAttempts = 2 };
}
