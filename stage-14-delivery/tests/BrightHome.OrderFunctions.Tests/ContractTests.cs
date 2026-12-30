using System.Text.Json;
using BrightHome.Orders;

namespace BrightHome.OrderFunctions.Tests;

/// <summary>
/// Contract tests (Chapter 14). The first checks a partner's published sample reply for
/// exactly the fields BrightHome's warehouse adapter reads. The second checks BrightHome's
/// own events for the fields each subscribing team has said it uses.
/// </summary>
public class ContractTests
{
    private static string Contracts(string file)
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null && !Directory.Exists(Path.Combine(dir.FullName, "contracts"))) dir = dir.Parent;
        return Path.Combine(dir?.FullName ?? throw new InvalidOperationException("contracts folder not found"), "contracts", file);
    }

    [Fact]
    public void Warehouse_reply_v2_still_contains_every_field_the_adapter_depends_on()
    {
        using var reply = JsonDocument.Parse(File.ReadAllText(Contracts("warehouse-reservation-v2.sample.json")));
        var root = reply.RootElement;

        // The six things BrightHome's adapter reads, and nothing else.
        Assert.Equal(JsonValueKind.String, root.GetProperty("reservationId").ValueKind);
        Assert.Equal(JsonValueKind.String, root.GetProperty("externalReference").ValueKind);
        Assert.Contains(root.GetProperty("status").GetString(), new[] { "RESERVED", "UNAVAILABLE" });
        Assert.True(root.GetProperty("expiresAt").TryGetDateTimeOffset(out _));
        Assert.Equal(JsonValueKind.String, root.GetProperty("lines")[0].GetProperty("sku").ValueKind);
        Assert.Equal(JsonValueKind.Number, root.GetProperty("lines")[0].GetProperty("units").ValueKind);
        // New fields, such as deliverySlot, are allowed: the adapter ignores what it does not use.
    }

    /// <summary>What each subscriber has said it reads from an event's detail (Chapter 7 and 10).</summary>
    public static TheoryData<string, string[]> Consumers => new()
    {
        { "order coordinator", ["eventId", "orderId"] },
        { "customer notifications", ["eventId", "orderId", "orderRevision", "customerId"] },
        { "reporting", ["eventId", "items"] },
        { "loyalty (Chapter 8)", ["eventId", "orderId", "orderRevision", "customerId", "total", "currency"] },
    };

    [Theory]
    [MemberData(nameof(Consumers))]
    public void Every_order_event_carries_the_fields_its_subscribers_use(string consumer, string[] fields)
    {
        var now = new DateTimeOffset(2026, 10, 13, 14, 2, 15, TimeSpan.Zero);
        var order = new OrderRecord("BH1042", "C2207", "S900", [new PricedLine("LAMP01", 1, 24.50m)], 1.72m, 5.00m, 31.22m, "USD",
            new DeliveryAddress("14 Orchard Row", "Columbus", "OH", "43215-1204", "US"), "PA311", "Received", now, now, 1);
        foreach (var type in new[] { "OrderReceived", "StockReserved", "PaymentConfirmed", "ShipmentRequested", "OrderShipped", "SaleConfirmed" })
        {
            using var detail = JsonDocument.Parse(OrderEvents.For("E100", type, order, now).Detail);
            foreach (var field in fields)
                Assert.True(detail.RootElement.TryGetProperty(field, out _), $"{type} is missing {field}, which {consumer} uses");
            // And no event carries personal data (Chapter 7, "How much to put in an event").
            Assert.DoesNotContain("Orchard", detail.RootElement.GetRawText(), StringComparison.Ordinal);
        }
    }
}
