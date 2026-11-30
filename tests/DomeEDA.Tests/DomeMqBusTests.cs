using System.Net;
using DomeMQ.Client;
using DomeMQ.Server;

namespace DomeEDA.Tests;

public class DomeMqBusTests
{
    [Fact]
    public async Task CommandAndEventFanOut_PreserveOrderCorrelationAndCausation()
    {
        await using DomeMqFixture fixture = await DomeMqFixture.StartAsync();
        await using DomeMqBus bus = await ConnectAsync(fixture.Port);
        var orders = new List<string>();
        var ordersDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var billing = new TaskCompletionSource<OrderPlaced>(TaskCreationOptions.RunContinuationsAsynchronously);
        var warehouse = new TaskCompletionSource<OrderPlaced>(TaskCreationOptions.RunContinuationsAsynchronously);
        var reserved = new TaskCompletionSource<ReserveStock>(TaskCreationOptions.RunContinuationsAsynchronously);
        Guid? commandId = null;
        Guid? causation = null;
        Guid? correlation = null;

        bus.Subscribe(new DelegateCommandHandler<PlaceOrder>(async (command, context, cancellationToken) =>
        {
            lock (orders)
            {
                orders.Add(command.OrderId);
                if (orders.Count == 2)
                {
                    ordersDone.TrySetResult();
                }
            }

            if (command.OrderId == "o1")
            {
                commandId = context.MessageId;
                await context.Events.PublishAsync(
                    new OrderPlaced(command.OrderId, command.Sku, command.Quantity),
                    cancellationToken: cancellationToken);
            }
        }));
        bus.Subscribe("billing", new DelegateEventHandler<OrderPlaced>(async (message, context, cancellationToken) =>
        {
            causation = context.CausationId;
            correlation = context.CorrelationId;
            billing.TrySetResult(message);
            await context.Commands.SendAsync(
                new ReserveStock(message.OrderId, message.Sku, message.Quantity),
                cancellationToken: cancellationToken);
        }));
        bus.Subscribe("warehouse", new DelegateEventHandler<OrderPlaced>((message, _) => warehouse.TrySetResult(message)));
        bus.Subscribe(new DelegateCommandHandler<ReserveStock>((command, _) => reserved.TrySetResult(command)));

        await bus.SendAsync(new PlaceOrder("o1", "sku", 2));
        await bus.SendAsync(new PlaceOrder("o2", "sku", 1));

        await WaitAsync(ordersDone.Task);
        OrderPlaced billed = await WaitAsync(billing.Task);
        OrderPlaced stored = await WaitAsync(warehouse.Task);
        ReserveStock stock = await WaitAsync(reserved.Task);

        Assert.Equal(["o1", "o2"], orders);
        Assert.Equal("o1", billed.OrderId);
        Assert.Equal("sku", stored.Sku);
        Assert.Equal(2, stock.Quantity);
        Assert.Equal(commandId, causation);
        Assert.Equal(commandId, correlation);
    }

    [Fact]
    public async Task RemoteSubscriber_ReceivesACopyFromAnotherConnection()
    {
        await using DomeMqFixture fixture = await DomeMqFixture.StartAsync();
        await using DomeMqBus handler = await ConnectAsync(fixture.Port);
        var seen = new TaskCompletionSource<OrderPlaced>(TaskCreationOptions.RunContinuationsAsynchronously);
        handler.Subscribe("billing", new DelegateEventHandler<OrderPlaced>((message, _) => seen.TrySetResult(message)));
        await using DomeMqBus sender = await ConnectAsync(fixture.Port, new Dictionary<Type, IReadOnlyCollection<string>>
        {
            [typeof(OrderPlaced)] = ["billing"]
        });

        await sender.PublishAsync(new OrderPlaced("o9", "sku", 4));

        OrderPlaced received = await WaitAsync(seen.Task);
        Assert.Equal(4, received.Quantity);
        Assert.Contains(sender.Publications.Snapshot(), message => message.Body is OrderPlaced placed && placed.OrderId == "o9");
    }

    [Fact]
    public async Task FinalFailure_IsPushedToTheDeadLetterQueue()
    {
        await using DomeMqFixture fixture = await DomeMqFixture.StartAsync();
        await using DomeMqBus bus = await ConnectAsync(fixture.Port, pipeline: new PipelineOptions
        {
            Retry = RetryPolicy.Fixed(2, TimeSpan.Zero)
        });
        bus.Subscribe(new DelegateCommandHandler<PlaceOrder>((_, _) => throw new InvalidOperationException("nope")));

        await bus.SendAsync(new PlaceOrder("o1", "sku", 1));

        DeadLetterMessage? letter = null;
        DateTime deadline = DateTime.UtcNow + TimeSpan.FromSeconds(8);
        while (DateTime.UtcNow < deadline)
        {
            IReadOnlyList<DeadLetterMessage> batch = await bus.DrainDeadLettersAsync();
            if (batch.Count > 0)
            {
                letter = batch[0];
                break;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(50));
        }

        Assert.NotNull(letter);
        Assert.Equal(2, letter.Attempts);
        Assert.Contains("nope", letter.Error, StringComparison.Ordinal);
        Assert.Equal(MessageKind.Command, letter.Envelope.Kind);
    }

    [Fact]
    public async Task SendBeforeTheHandlerSubscribes_FailsClearly()
    {
        await using DomeMqFixture fixture = await DomeMqFixture.StartAsync();
        await using DomeMqBus sender = await ConnectAsync(fixture.Port);

        DomeEdaException exception = await Assert.ThrowsAsync<DomeEdaException>(() =>
            sender.SendAsync(new PlaceOrder("o1", "sku", 1)).AsTask());

        Assert.Contains("must subscribe", exception.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task InvalidSubscriptionName_IsRejected()
    {
        await using DomeMqFixture fixture = await DomeMqFixture.StartAsync();
        await using DomeMqBus bus = await ConnectAsync(fixture.Port);

        Assert.Throws<ArgumentException>(() =>
            bus.Subscribe("not a name", new DelegateEventHandler<OrderPlaced>((_, _) => { })));
    }

    private static Task<DomeMqBus> ConnectAsync(
        int port,
        IReadOnlyDictionary<Type, IReadOnlyCollection<string>>? remote = null,
        PipelineOptions? pipeline = null)
    {
        return DomeMqBus.ConnectAsync(new DomeMqBusOptions
        {
            Client = new DomeMqClientOptions
            {
                Host = "127.0.0.1",
                Port = port,
                HeartbeatInterval = TimeSpan.Zero,
                RequestTimeout = TimeSpan.FromSeconds(5)
            },
            PopTimeout = TimeSpan.FromMilliseconds(100),
            RemoteEventSubscribers = remote ?? new Dictionary<Type, IReadOnlyCollection<string>>(),
            Pipeline = pipeline ?? new PipelineOptions()
        });
    }

    private static async Task WaitAsync(Task task)
    {
        Task completed = await Task.WhenAny(task, Task.Delay(TimeSpan.FromSeconds(10)));
        Assert.True(ReferenceEquals(task, completed), "Timed out waiting for a DomeMQ handler.");
        await task;
    }

    private static async Task<T> WaitAsync<T>(Task<T> task)
    {
        Task completed = await Task.WhenAny(task, Task.Delay(TimeSpan.FromSeconds(10)));
        Assert.True(ReferenceEquals(task, completed), "Timed out waiting for a DomeMQ handler.");
        return await task;
    }

    private sealed class DomeMqFixture : IAsyncDisposable
    {
        private DomeMqFixture(DomeMqBroker broker, int port)
        {
            Broker = broker;
            Port = port;
        }

        public DomeMqBroker Broker { get; }

        public int Port { get; }

        public static async Task<DomeMqFixture> StartAsync()
        {
            DomeMqOptions options = DomeMqOptions.CreateDefault();
            options.Listeners[0].Host = "127.0.0.1";
            options.Listeners[0].Port = 0;
            options.Timeouts.HeartbeatInterval = TimeSpan.Zero;
            var broker = new DomeMqBroker(options);
            await broker.StartAsync();
            var endpoint = (IPEndPoint)broker.Listeners[0].LocalEndPoint!;
            return new DomeMqFixture(broker, endpoint.Port);
        }

        public ValueTask DisposeAsync() => Broker.DisposeAsync();
    }
}
