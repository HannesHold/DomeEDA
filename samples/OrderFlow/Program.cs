using System.Net;
using DomeEDA;
using DomeEDA.DomeMQ;
using DomeMQ.Client;
using DomeMQ.Server;

if (args.Contains("--domemq"))
{
    await RunDomeMqAsync();
}
else
{
    await RunInMemoryAsync();
}

static async Task RunInMemoryAsync()
{
    var bus = new InMemoryBus();
    Subscribe(bus, bus);
    await bus.SendAsync(new PlaceOrder("o-1001", "dome-mug", 2));
    Console.WriteLine("In-memory bus accepted:");
    foreach (CapturedMessage message in bus.Publications.Snapshot())
    {
        Console.WriteLine($"  {message.Envelope.Kind} {message.Body.GetType().Name} id={message.Envelope.MessageId:D} causation={message.Envelope.CausationId:D}");
    }
}

static async Task RunDomeMqAsync()
{
    DomeMqOptions brokerOptions = DomeMqOptions.CreateDefault();
    brokerOptions.Listeners[0].Host = "127.0.0.1";
    brokerOptions.Listeners[0].Port = 0;
    brokerOptions.Timeouts.HeartbeatInterval = TimeSpan.Zero;
    await using var broker = new DomeMqBroker(brokerOptions);
    await broker.StartAsync();
    int port = ((IPEndPoint)broker.Listeners[0].LocalEndPoint!).Port;
    Console.WriteLine($"DomeMQ broker listening on 127.0.0.1:{port}.");

    var reserved = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
    await using DomeMqBus bus = await DomeMqBus.ConnectAsync(new DomeMqBusOptions
    {
        Client = new DomeMqClientOptions
        {
            Host = "127.0.0.1",
            Port = port,
            HeartbeatInterval = TimeSpan.Zero
        }
    });
    Subscribe(bus, bus, reserved);

    await bus.SendAsync(new PlaceOrder("o-1001", "dome-mug", 2));
    Task completed = await Task.WhenAny(reserved.Task, Task.Delay(TimeSpan.FromSeconds(10)));
    if (!ReferenceEquals(completed, reserved.Task))
    {
        throw new TimeoutException("The reserve-stock handler did not run.");
    }

    await reserved.Task;
    Console.WriteLine("DomeMQ bus finished the order flow.");
}

static void Subscribe(IEventBus events, ICommandBus commands, TaskCompletionSource? reserved = null)
{
    commands.Subscribe(new PlaceOrderHandler());
    events.Subscribe(new OrderPlacedHandler());
    commands.Subscribe(new ReserveStockHandler(reserved));
}

internal sealed record PlaceOrder(string OrderId, string Sku, int Quantity) : ICommand;

internal sealed record OrderPlaced(string OrderId, string Sku, int Quantity) : IEvent;

internal sealed record ReserveStock(string OrderId, string Sku, int Quantity) : ICommand;

internal sealed class PlaceOrderHandler : CommandHandler<PlaceOrder>
{
    public override async ValueTask HandleAsync(PlaceOrder command, IMessageContext context, CancellationToken cancellationToken)
    {
        await context.Events.PublishAsync(
            new OrderPlaced(command.OrderId, command.Sku, command.Quantity),
            cancellationToken: cancellationToken);
    }
}

internal sealed class OrderPlacedHandler : EventHandlerBase<OrderPlaced>
{
    public override async ValueTask HandleAsync(OrderPlaced message, IMessageContext context, CancellationToken cancellationToken)
    {
        Console.WriteLine($"Order {message.OrderId} placed: {message.Quantity} x {message.Sku}.");
        await context.Commands.SendAsync(
            new ReserveStock(message.OrderId, message.Sku, message.Quantity),
            cancellationToken: cancellationToken);
    }
}

internal sealed class ReserveStockHandler : CommandHandler<ReserveStock>
{
    private readonly TaskCompletionSource? _done;

    public ReserveStockHandler(TaskCompletionSource? done) => _done = done;

    public override ValueTask HandleAsync(ReserveStock command, IMessageContext context, CancellationToken cancellationToken)
    {
        Console.WriteLine($"Reserved {command.Quantity} x {command.Sku} for {command.OrderId}.");
        _done?.TrySetResult();
        return ValueTask.CompletedTask;
    }
}
