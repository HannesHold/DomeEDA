# Order flow

A place-order command publishes `OrderPlaced`, and that handler sends `ReserveStock`.

In-memory bus, no broker:

```bash
dotnet run --project samples/OrderFlow
```

Embedded DomeMQ broker on an ephemeral port:

```bash
dotnet run --project samples/OrderFlow -- --domemq
```

The sample references the DomeEDA projects and the `DomeMQ.Server` package. It is not packed.
