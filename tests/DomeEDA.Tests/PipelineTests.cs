namespace DomeEDA.Tests;

public class PipelineTests
{
    [Fact]
    public async Task Retry_InvokesTheSameHandlerInstanceUntilItSucceeds()
    {
        int created = 0;
        int calls = 0;
        var bus = Bus(RetryPolicy.Fixed(3, TimeSpan.Zero), deadLetter: null, swallow: false);
        bus.Subscribe<PlaceOrder>(() =>
        {
            created++;
            return new DelegateCommandHandler<PlaceOrder>((_, _) =>
            {
                calls++;
                if (calls < 3)
                {
                    throw new InvalidOperationException("again");
                }
            });
        });

        await bus.SendAsync(new PlaceOrder("o1", "sku", 1));

        Assert.Equal(1, created);
        Assert.Equal(3, calls);
    }

    [Fact]
    public async Task ExhaustedRetry_WritesOneDeadLetterAndRethrows()
    {
        var sink = new InMemoryDeadLetterSink();
        var logger = new RecordingLogger();
        var bus = Bus(RetryPolicy.Fixed(3, TimeSpan.Zero), sink, swallow: false, logger);
        bus.Subscribe(new DelegateCommandHandler<PlaceOrder>((_, _) => throw new InvalidOperationException("nope")));

        InvalidOperationException exception = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            bus.SendAsync(new PlaceOrder("o1", "sku", 1)).AsTask());

        DeadLetter letter = Assert.Single(sink.Items);
        Assert.Equal(3, letter.Attempts);
        Assert.Same(exception, letter.Error);
        Assert.Equal(typeof(PlaceOrder), letter.Message!.GetType());
        Assert.True(logger.Contains(EdaLogLevel.Error, "Failed"));
        Assert.True(logger.Contains(EdaLogLevel.Warning, "Attempt 1 of 3"));
        Assert.True(logger.Contains(EdaLogLevel.Warning, "Attempt 2 of 3"));
    }

    [Fact]
    public async Task ShouldRetryFalse_DoesNotRetry()
    {
        var sink = new InMemoryDeadLetterSink();
        int calls = 0;
        var policy = new RetryPolicy
        {
            MaxAttempts = 5,
            Delay = TimeSpan.Zero,
            ShouldRetry = static exception => exception is TimeoutException
        };
        var bus = Bus(policy, sink, swallow: false);
        bus.Subscribe(new DelegateCommandHandler<PlaceOrder>((_, _) =>
        {
            calls++;
            throw new InvalidOperationException("nope");
        }));

        await Assert.ThrowsAsync<InvalidOperationException>(() => bus.SendAsync(new PlaceOrder("o1", "sku", 1)).AsTask());

        Assert.Equal(1, calls);
        Assert.Equal(1, Assert.Single(sink.Items).Attempts);
    }

    [Fact]
    public async Task SwallowAfterDeadLetter_CompletesThePublish()
    {
        var sink = new InMemoryDeadLetterSink();
        var bus = Bus(RetryPolicy.None, sink, swallow: true);
        bus.Subscribe(new DelegateEventHandler<OrderPlaced>((_, _) => throw new InvalidOperationException("nope")));

        await bus.PublishAsync(new OrderPlaced("o1", "sku", 1));

        Assert.Single(sink.Items);
    }

    [Fact]
    public async Task SuccessfulHandle_IsLogged()
    {
        var logger = new RecordingLogger();
        var bus = Bus(RetryPolicy.None, deadLetter: null, swallow: false, logger);
        bus.Subscribe(new DelegateCommandHandler<PlaceOrder>((_, _) => { }));

        await bus.SendAsync(new PlaceOrder("o1", "sku", 1));

        Assert.True(logger.Contains(EdaLogLevel.Information, "Handling"));
        Assert.True(logger.Contains(EdaLogLevel.Debug, "Handled"));
    }

    [Fact]
    public async Task CancelDuringRetryDelay_StopsTheLoop()
    {
        var bus = Bus(RetryPolicy.Fixed(5, TimeSpan.FromSeconds(30)), deadLetter: null, swallow: false);
        using var cancellation = new CancellationTokenSource();
        bus.Subscribe(new DelegateCommandHandler<PlaceOrder>((_, _) => throw new InvalidOperationException("again")));
        Task send = bus.SendAsync(new PlaceOrder("o1", "sku", 1), cancellationToken: cancellation.Token).AsTask();
        await cancellation.CancelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => send);
    }

    private static InMemoryBus Bus(RetryPolicy retry, IDeadLetterSink? deadLetter, bool swallow, RecordingLogger? logger = null)
    {
        return new InMemoryBus(new InMemoryBusOptions
        {
            Pipeline = new PipelineOptions
            {
                Logger = logger is null ? NullEdaLogger.Instance : logger,
                Retry = retry,
                DeadLetter = deadLetter,
                SwallowAfterDeadLetter = swallow
            }
        });
    }
}
