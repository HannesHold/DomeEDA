namespace DomeEDA.Tests;

public class DomeMqMappingTests
{
    [Fact]
    public void DefaultNames_UseQueuePrefixesPerCommandAndSubscriber()
    {
        var names = new DomeMqChannelNames();
        Assert.Equal(
            "eda.commands." + MessageTypeName.ChannelSegment(typeof(PlaceOrder)),
            names.CommandChannel(typeof(PlaceOrder)));
        Assert.Equal(
            "eda.events." + MessageTypeName.ChannelSegment(typeof(OrderPlaced)) + ".billing",
            names.EventChannel(typeof(OrderPlaced), "billing"));
        Assert.Equal("eda.dead-letter", names.DeadLetterChannel());
    }

    [Fact]
    public void OverlongChannelName_Throws()
    {
        var names = new DomeMqChannelNames();
        DomeEdaException exception = Assert.Throws<DomeEdaException>(() => DomeMqChannelNames.Validate(new string('a', 300)));
        Assert.Contains("256", exception.Message, StringComparison.Ordinal);
    }
}
