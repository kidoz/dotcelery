using System.Text.Json;
using System.Text.Json.Serialization;
using DotCelery.Core.Exceptions;

namespace DotCelery.Core.Signals;

// A thrown exception contains reflection metadata and arbitrary application data. Only the
// bounded diagnostic message crosses the queue. Never instantiate a type named by the sender.
internal sealed class SignalExceptionConverter : JsonConverter<Exception>
{
    public override Exception Read(
        ref Utf8JsonReader reader,
        Type typeToConvert,
        JsonSerializerOptions options
    )
    {
        using var document = JsonDocument.ParseValue(ref reader);
        var error = document.RootElement;
        if (
            error.ValueKind != JsonValueKind.Object
            || (
                error.TryGetProperty("version", out var version)
                && (
                    version.ValueKind != JsonValueKind.Number
                    || !version.TryGetInt32(out var number)
                    || number != 1
                )
            )
            || !(
                error.TryGetProperty("message", out var message)
                || error.TryGetProperty("Message", out message)
            )
            || message.ValueKind != JsonValueKind.String
        )
            throw new JsonException("Invalid queued exception record.");

        return new TaskExecutionException(Bound(message.GetString()!));
    }

    public override void Write(
        Utf8JsonWriter writer,
        Exception value,
        JsonSerializerOptions options
    )
    {
        writer.WriteStartObject();
        writer.WriteNumber("version", 1);
        writer.WriteString("message", Bound(value.Message));
        writer.WriteEndObject();
    }

    private static string Bound(string message) =>
        message.Length > 1024 ? message[..1024] : message;
}
