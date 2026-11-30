namespace DomeEDA.Tests;

public class ScenarioTests
{
    [Fact]
    public async Task GivenWhenThen_ReportsOnlyWhatHandlingProduced()
    {
        var clock = new FakeClock();
        var bus = new InMemoryBus(new InMemoryBusOptions { Clock = clock });
        bus.Subscribe(new DelegateEventHandler<CustomerRegistered>(async (_, context, cancellationToken) =>
        {
            await context.Events.PublishAsync(new OrderPlaced("from-given", "x", 1), cancellationToken: cancellationToken);
        }));
        bus.Subscribe(new DelegateCommandHandler<PlaceOrder>(async (command, context, cancellationToken) =>
        {
            await context.Events.PublishAsync(
                new OrderPlaced(command.OrderId, command.Sku, command.Quantity),
                cancellationToken: cancellationToken);
            await context.Commands.SendAsync(
                new ReserveStock(command.OrderId, command.Sku, command.Quantity),
                cancellationToken: cancellationToken);
        }));
        bus.Subscribe(new DelegateCommandHandler<ReserveStock>((_, _) => { }));

        ScenarioResult result = await Scenario.For(bus)
            .Given(new CustomerRegistered("c1", "Ada"))
            .When(new PlaceOrder("o1", "sku", 2));

        result.Published<OrderPlaced>(placed =>
        {
            Assert.Equal("o1", placed.OrderId);
            Assert.Equal(2, placed.Quantity);
        }).Sent<ReserveStock>(stock => Assert.Equal("sku", stock.Sku));
        Assert.DoesNotContain(result.Messages, message => message.Body is CustomerRegistered);
        Assert.DoesNotContain(result.Messages, message => message.Body is OrderPlaced placed && placed.OrderId == "from-given");
        Assert.Contains(bus.Publications.Snapshot(), message => message.Body is CustomerRegistered);
        Assert.Equal(clock.UtcNow, result.EnvelopeOf<OrderPlaced>().Timestamp);
        Assert.NotNull(result.EnvelopeOf<OrderPlaced>().CausationId);
        Assert.Equal(result.EnvelopeOf<OrderPlaced>().CausationId, result.EnvelopeOf<ReserveStock>().CausationId);
        Assert.Equal(result.EnvelopeOf<OrderPlaced>().CorrelationId, result.EnvelopeOf<ReserveStock>().CorrelationId);
    }

    [Fact]
    public async Task EmptyOutcome_PassesNothingAssertions()
    {
        var bus = new InMemoryBus();
        bus.Subscribe(new DelegateCommandHandler<PlaceOrder>((_, _) => { }));

        ScenarioResult result = await Scenario.For(bus).When(new PlaceOrder("o1", "sku", 1));

        result.PublishedNothing().SentNothing();
    }

    [Fact]
    public async Task PublishedInOrder_MatchesHandlerOutput()
    {
        var bus = new InMemoryBus();
        bus.Subscribe(new DelegateCommandHandler<PlaceOrder>(async (_, context, cancellationToken) =>
        {
            await context.Events.PublishAsync(new CustomerRegistered("c1", "Ada"), cancellationToken: cancellationToken);
            await context.Events.PublishAsync(new OrderPlaced("o1", "sku", 1), cancellationToken: cancellationToken);
        }));

        ScenarioResult result = await Scenario.For(bus).When(new PlaceOrder("o1", "sku", 1));

        result.PublishedInOrder(typeof(CustomerRegistered), typeof(OrderPlaced));
    }

    [Fact]
    public async Task MissingEvent_ThrowsAnAssertion()
    {
        var bus = new InMemoryBus();
        bus.Subscribe(new DelegateCommandHandler<PlaceOrder>((_, _) => { }));
        ScenarioResult result = await Scenario.For(bus).When(new PlaceOrder("o1", "sku", 1));

        ScenarioAssertionException exception = Assert.Throws<ScenarioAssertionException>(() => result.Published<OrderPlaced>());
        Assert.Contains(nameof(OrderPlaced), exception.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task SecondWhen_Throws()
    {
        var bus = new InMemoryBus();
        bus.Subscribe(new DelegateCommandHandler<PlaceOrder>((_, _) => { }));
        Scenario scenario = Scenario.For(bus);
        await scenario.When(new PlaceOrder("o1", "sku", 1));

        await Assert.ThrowsAsync<InvalidOperationException>(() => scenario.When(new PlaceOrder("o2", "sku", 1)));
    }
}
