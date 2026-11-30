namespace DomeEDA.Tests;

public class InMemoryBusTests
{
    [Fact]
    public async Task Command_InvokesTheSingleHandler()
    {
        var bus = new InMemoryBus();
        PlaceOrder? seen = null;
        bus.Subscribe(new DelegateCommandHandler<PlaceOrder>((command, _) => seen = command));

        await bus.SendAsync(new PlaceOrder("o1", "sku", 3));

        Assert.NotNull(seen);
        Assert.Equal("o1", seen.OrderId);
        Assert.Equal(3, seen.Quantity);
    }

    [Fact]
    public void SecondCommandHandler_Throws()
    {
        var bus = new InMemoryBus();
        bus.Subscribe(new DelegateCommandHandler<PlaceOrder>((_, _) => { }));
        DuplicateHandlerException exception = Assert.Throws<DuplicateHandlerException>(() =>
            bus.Subscribe(new DelegateCommandHandler<PlaceOrder>((_, _) => { })));
        Assert.Contains("exactly one handler", exception.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Unregister_AllowsAReplacementCommandHandler()
    {
        var bus = new InMemoryBus();
        int calls = 0;
        IDisposable subscription = bus.Subscribe(new DelegateCommandHandler<PlaceOrder>((_, _) => calls++));
        subscription.Dispose();
        bus.Subscribe(new DelegateCommandHandler<PlaceOrder>((_, _) => calls += 10));

        await bus.SendAsync(new PlaceOrder("o1", "sku", 1));

        Assert.Equal(10, calls);
    }

    [Fact]
    public async Task MissingCommandHandler_Throws()
    {
        var bus = new InMemoryBus();
        HandlerNotFoundException exception = await Assert.ThrowsAsync<HandlerNotFoundException>(() =>
            bus.SendAsync(new PlaceOrder("o1", "sku", 1)).AsTask());
        Assert.Equal(typeof(PlaceOrder), exception.MessageType);
        Assert.Empty(bus.Publications.Snapshot());
    }

    [Fact]
    public async Task Events_RunEveryHandlerInRegistrationOrder()
    {
        var bus = new InMemoryBus();
        var order = new List<string>();
        bus.Subscribe(new NamedHandler("a", order));
        bus.Subscribe(new NamedHandler("b", order));

        await bus.PublishAsync(new OrderPlaced("o1", "sku", 1));

        Assert.Equal(["a", "b"], order);
    }

    [Fact]
    public async Task Unsubscribe_StopsEventDelivery()
    {
        var bus = new InMemoryBus();
        var order = new List<string>();
        IDisposable subscription = bus.Subscribe(new NamedHandler("a", order));
        subscription.Dispose();

        await bus.PublishAsync(new OrderPlaced("o1", "sku", 1));

        Assert.Empty(order);
        Assert.Single(bus.Publications.Snapshot());
    }

    [Fact]
    public async Task Factory_IsCalledOncePerDelivery()
    {
        var bus = new InMemoryBus();
        int created = 0;
        bus.Subscribe<OrderPlaced>(() =>
        {
            created++;
            return new DelegateEventHandler<OrderPlaced>((_, _) => { });
        });

        await bus.PublishAsync(new OrderPlaced("o1", "sku", 1));
        await bus.PublishAsync(new OrderPlaced("o2", "sku", 1));

        Assert.Equal(2, created);
    }

    [Fact]
    public async Task NestedPublish_InheritsCorrelationAndCausation()
    {
        var bus = new InMemoryBus();
        Guid? causation = null;
        Guid? correlation = null;
        var commandId = Guid.Parse("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee");
        var correlationId = Guid.Parse("11111111-2222-3333-4444-555555555555");
        bus.Subscribe(new DelegateCommandHandler<PlaceOrder>(async (_, context, cancellationToken) =>
        {
            await context.Events.PublishAsync(new OrderPlaced("o1", "sku", 1), cancellationToken: cancellationToken);
        }));
        bus.Subscribe(new DelegateEventHandler<OrderPlaced>((_, context) =>
        {
            causation = context.CausationId;
            correlation = context.CorrelationId;
        }));

        await bus.SendAsync(
            new PlaceOrder("o1", "sku", 1),
            new DeliveryOptions { MessageId = commandId, CorrelationId = correlationId });

        Assert.Equal(correlationId, correlation);
        Assert.Equal(commandId, causation);
    }

    [Fact]
    public async Task OverrideCausation_ClearsInheritedId()
    {
        var bus = new InMemoryBus();
        Guid? causation = Guid.NewGuid();
        bool observed = false;
        bus.Subscribe(new DelegateCommandHandler<PlaceOrder>(async (_, context, cancellationToken) =>
        {
            await context.Events.PublishAsync(
                new OrderPlaced("o1", "sku", 1),
                new DeliveryOptions { OverrideCausationId = true, CausationId = null },
                cancellationToken);
        }));
        bus.Subscribe(new DelegateEventHandler<OrderPlaced>((_, context) =>
        {
            observed = true;
            causation = context.CausationId;
        }));

        await bus.SendAsync(new PlaceOrder("o1", "sku", 1));

        Assert.True(observed);
        Assert.Null(causation);
    }

    [Fact]
    public async Task CustomHeader_IsVisibleAndStandardHeadersMatchTheEnvelope()
    {
        var bus = new InMemoryBus();
        IMessageContext? seen = null;
        var messageId = Guid.Parse("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee");
        bus.Subscribe(new DelegateCommandHandler<PlaceOrder>((_, context) => seen = context));

        await bus.SendAsync(
            new PlaceOrder("o1", "sku", 1),
            new DeliveryOptions
            {
                MessageId = messageId,
                Headers = new Dictionary<string, string>
                {
                    ["tenant"] = "acme",
                    [MessageHeaders.MessageId] = "overwritten"
                }
            });

        Assert.NotNull(seen);
        Assert.Equal("acme", seen.Headers["tenant"]);
        Assert.Equal(messageId.ToString("D"), seen.Headers[MessageHeaders.MessageId]);
        Assert.Equal(messageId, seen.MessageId);
    }

    [Fact]
    public async Task Timestamp_ComesFromTheClock()
    {
        var clock = new FakeClock();
        var bus = new InMemoryBus(new InMemoryBusOptions { Clock = clock });
        DateTimeOffset? seen = null;
        bus.Subscribe(new DelegateEventHandler<OrderPlaced>((_, context) => seen = context.Timestamp));

        await bus.PublishAsync(new OrderPlaced("o1", "sku", 1));

        Assert.Equal(clock.UtcNow, seen);
    }

    [Fact]
    public async Task BaseClasses_AreInvoked()
    {
        var bus = new InMemoryBus();
        var handler = new CountingHandler();
        bus.Subscribe(handler);

        await bus.PublishAsync(new Noted("hello"));

        Assert.Equal(1, handler.Count);
        Assert.Equal("hello", handler.Last);
    }

    [Fact]
    public async Task OneFailingEventHandler_PreservesTheOriginalException()
    {
        var bus = new InMemoryBus();
        bus.Subscribe(new DelegateEventHandler<OrderPlaced>((_, _) => throw new InvalidOperationException("boom")));

        InvalidOperationException exception = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            bus.PublishAsync(new OrderPlaced("o1", "sku", 1)).AsTask());
        Assert.Equal("boom", exception.Message);
    }

    [Fact]
    public async Task TwoFailingEventHandlers_AreAggregatedAndBothRun()
    {
        var bus = new InMemoryBus();
        int second = 0;
        bus.Subscribe(new DelegateEventHandler<OrderPlaced>((_, _) => throw new InvalidOperationException("first")));
        bus.Subscribe(new DelegateEventHandler<OrderPlaced>((_, _) =>
        {
            second++;
            throw new InvalidOperationException("second");
        }));

        AggregateException exception = await Assert.ThrowsAsync<AggregateException>(() =>
            bus.PublishAsync(new OrderPlaced("o1", "sku", 1)).AsTask());

        Assert.Equal(1, second);
        Assert.Equal(2, exception.InnerExceptions.Count);
    }

    [Fact]
    public async Task Cancellation_IsHonored()
    {
        var bus = new InMemoryBus();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cancellation = new CancellationTokenSource();
        bus.Subscribe(new DelegateCommandHandler<PlaceOrder>(async (_, _, token) =>
        {
            started.TrySetResult();
            await Task.Delay(Timeout.Infinite, token);
        }));

        Task send = bus.SendAsync(new PlaceOrder("o1", "sku", 1), cancellationToken: cancellation.Token).AsTask();
        await started.Task.WaitAsync(TimeSpan.FromSeconds(2));
        await cancellation.CancelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => send);
    }

    [Fact]
    public async Task DisposedBus_RejectsPublish()
    {
        var bus = new InMemoryBus();
        await bus.DisposeAsync();
        Assert.Throws<ObjectDisposedException>(() => bus.PublishAsync(new OrderPlaced("o1", "sku", 1)));
    }

    private sealed class NamedHandler : EventHandlerBase<OrderPlaced>
    {
        private readonly string _name;
        private readonly List<string> _order;

        public NamedHandler(string name, List<string> order)
        {
            _name = name;
            _order = order;
        }

        public override ValueTask HandleAsync(OrderPlaced message, IMessageContext context, CancellationToken cancellationToken)
        {
            _order.Add(_name);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class CountingHandler : EventHandlerBase<Noted>
    {
        public int Count { get; private set; }

        public string? Last { get; private set; }

        public override ValueTask HandleAsync(Noted message, IMessageContext context, CancellationToken cancellationToken)
        {
            Count++;
            Last = message.Text;
            return ValueTask.CompletedTask;
        }
    }
}
