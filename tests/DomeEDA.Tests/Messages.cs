namespace DomeEDA.Tests;

public sealed record PlaceOrder(string OrderId, string Sku, int Quantity) : ICommand;

public sealed record OrderPlaced(string OrderId, string Sku, int Quantity) : IEvent;

public sealed record ReserveStock(string OrderId, string Sku, int Quantity) : ICommand;

public sealed record CustomerRegistered(string CustomerId, string Name) : IEvent;

public sealed class Noted : Event
{
    public Noted(string text) => Text = text;

    public string Text { get; }
}
