using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using DotCelery.Core.Signals;

namespace DotCelery.Tests.Unit.Signals;

/// <summary>
/// Tests that <see cref="SignalMessage.Deserialize"/> rejects untrusted types so
/// a poisoned signal queue cannot trigger gadget deserialization.
/// </summary>
public sealed class SignalMessageDeserializationTests
{
    [Fact]
    public void Deserialize_RejectsTypeThatIsNotITaskSignal()
    {
        var poisoned = new SignalMessage
        {
            Id = "msg-1",
            SignalType = typeof(System.IO.FileInfo).AssemblyQualifiedName!,
            TaskId = "task-1",
            TaskName = "evil.task",
            Payload = JsonSerializer.Serialize(new { Path = "/etc/passwd" }),
            CreatedAt = DateTimeOffset.UtcNow,
        };

        var ex = Assert.Throws<InvalidOperationException>(() => poisoned.Deserialize());
        Assert.Contains("Refusing to deserialize", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Deserialize_RejectsAbstractTypeEvenIfAssignable()
    {
        var poisoned = new SignalMessage
        {
            Id = "msg-1",
            SignalType = typeof(AbstractSignal).AssemblyQualifiedName!,
            TaskId = "task-1",
            TaskName = "task",
            Payload = "{}",
            CreatedAt = DateTimeOffset.UtcNow,
        };

        Assert.Throws<InvalidOperationException>(() => poisoned.Deserialize());
    }

    [Fact]
    public void RetrySignal_OnlyCarriesBoundedDiagnosticText()
    {
        var signal = new TaskRetrySignal
        {
            TaskId = "retry",
            TaskName = "test.task",
            Timestamp = DateTimeOffset.UtcNow,
            Exception = new InvalidOperationException(
                new string('x', 2048),
                new IOException("private")
            ),
        };
        var envelope = SignalMessage.Create(signal);
        Assert.DoesNotContain("private", envelope.Payload);
        var restored = Assert.IsType<TaskRetrySignal>(envelope.Deserialize());
        Assert.Equal(1024, restored.Exception!.Message.Length);
        Assert.Null(restored.Exception.InnerException);
    }

    [Fact]
    public void FailureSignal_AcceptsLegacyMessageAndRejectsUnknownVersion()
    {
        var envelope = SignalMessage.Create(
            new TaskFailureSignal
            {
                TaskId = "failed",
                TaskName = "test.task",
                Timestamp = DateTimeOffset.UtcNow,
                Exception = new InvalidOperationException("legacy"),
                Duration = TimeSpan.Zero,
            }
        );
        var legacy = envelope with
        {
            Payload = envelope.Payload.Replace(
                "\"version\":1,\"message\"",
                "\"Message\"",
                StringComparison.Ordinal
            ),
        };
        Assert.NotEqual(envelope.Payload, legacy.Payload);
        Assert.Equal(
            "legacy",
            Assert.IsType<TaskFailureSignal>(legacy.Deserialize()).Exception.Message
        );
        var future = envelope with
        {
            Payload = envelope.Payload.Replace(
                "\"version\":1",
                "\"version\":2",
                StringComparison.Ordinal
            ),
        };
        Assert.Throws<JsonException>(() => future.Deserialize());
    }

    [Fact]
    public void Deserialize_AcceptsKnownTaskSignal()
    {
        var success = new TaskSuccessSignal
        {
            TaskId = "task-1",
            TaskName = "test.task",
            Timestamp = DateTimeOffset.UtcNow,
            Duration = TimeSpan.FromSeconds(2),
        };

        var message = SignalMessage.Create(success);
        Assert.Equal("task-success", message.SignalType);
        var roundtripped = message.Deserialize();

        Assert.IsType<TaskSuccessSignal>(roundtripped);
        Assert.Equal(success.TaskId, roundtripped.TaskId);
        var legacy = message with { SignalType = typeof(TaskSuccessSignal).AssemblyQualifiedName! };
        Assert.Equal(success.TaskId, legacy.Deserialize().TaskId);
    }

    [Fact]
    public void Deserialize_UnresolvableTypeName_ThrowsInvalidOperation()
    {
        var message = new SignalMessage
        {
            Id = "msg-1",
            SignalType = "System.DoesNotExist, NoSuchAssembly",
            TaskId = "task-1",
            TaskName = "task",
            Payload = "{}",
            CreatedAt = DateTimeOffset.UtcNow,
        };

        var ex = Assert.Throws<InvalidOperationException>(() => message.Deserialize());
        Assert.Contains("Cannot resolve signal type", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void RegisteredCustomSignal_UsesItsExplicitMetadataAndStableName()
    {
        var registry = new SignalTypeRegistry();
        var options = new JsonSerializerOptions
        {
            TypeInfoResolver = new DefaultJsonTypeInfoResolver(),
        };
        registry.Register("custom", options.GetTypeInfo(typeof(CustomSignal)));
        var signal = new CustomSignal("1", "task", DateTimeOffset.UtcNow, "value");
        var envelope = registry.Create(signal);
        Assert.Equal("custom", envelope.SignalType);
        Assert.Equal(signal, registry.Deserialize(envelope));
        Assert.Throws<InvalidOperationException>(() => envelope.Deserialize());
    }

    public sealed record CustomSignal(
        string TaskId,
        string TaskName,
        DateTimeOffset Timestamp,
        string Value
    ) : ITaskSignal;

    private abstract class AbstractSignal : ITaskSignal
    {
        public string TaskId { get; init; } = string.Empty;
        public string TaskName { get; init; } = string.Empty;
        public DateTimeOffset Timestamp { get; init; }
    }
}
