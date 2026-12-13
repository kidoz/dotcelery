# Task contracts

[Reference](README.md) / Task contracts

## Task interfaces

The interfaces live in `DotCelery.Abstractions` under the
`DotCelery.Core.Abstractions` namespace.

| Interface                | Contract                                                                       |
| ------------------------ | ------------------------------------------------------------------------------ |
| `ITask`                  | Declares `static abstract string TaskName`                                     |
| `ITask<TInput>`          | Returns `Task` from `ExecuteAsync(input, context, cancellationToken)`          |
| `ITask<TInput, TOutput>` | Returns `Task<TOutput>` from `ExecuteAsync(input, context, cancellationToken)` |

Input and output generic parameters are reference types. Inputs and outputs must
be serializable by the configured serializer. `ITaskContext` supplies execution
information and operations such as requesting a retry.

Source: [ITask.cs](../../src/DotCelery.Abstractions/Abstractions/ITask.cs) and
[ITaskContext.cs](../../src/DotCelery.Abstractions/Abstractions/ITaskContext.cs).

## Registration and submission

`AddTask<TTask>()` registers a task explicitly. With the analyzer package installed,
`RegisterTasks()` in `DotCelery.Generated` registers generated task metadata and
typed invokers for the assembly's tasks. The generator is the registration path
used by the Native AOT sample.

`ICeleryClient.SendAsync<TTask, TInput, TOutput>(input, options, cancellationToken)`
returns an `AsyncResult<TOutput>` through a `ValueTask`. Its `GetAsync` operation
waits for the result with an optional timeout. A task ID identifies a submission;
the task name identifies the registered implementation.

Source: [ICeleryClient.cs](../../src/DotCelery.Client/ICeleryClient.cs),
[analyzer documentation](../../src/DotCelery.Analyzers/README.md), and
[AOT sample](../../samples/DotCelery.AotSmoke/Program.cs).

## States

| State      | Meaning                       | Terminal |
| ---------- | ----------------------------- | -------- |
| `Pending`  | Waiting for execution         | No       |
| `Received` | Received by a worker          | No       |
| `Started`  | Execution has started         | No       |
| `Success`  | Completed successfully        | Yes      |
| `Failure`  | Failed                        | Yes      |
| `Revoked`  | Revoked or cancelled          | Yes      |
| `Rejected` | Rejected without retry        | Yes      |
| `Retry`    | Waiting for a retry           | No       |
| `Progress` | Reports execution progress    | No       |
| `Requeued` | Returned for later processing | No       |

The state validator allows these changes, in addition to idempotent same-state
updates:

| Current state  | Allowed next states                                                          |
| -------------- | ---------------------------------------------------------------------------- |
| No state       | `Pending`, `Received`                                                        |
| `Pending`      | `Received`, `Revoked`, `Rejected`                                            |
| `Received`     | `Started`, `Revoked`, `Rejected`                                             |
| `Started`      | `Success`, `Failure`, `Retry`, `Revoked`, `Rejected`, `Requeued`, `Progress` |
| `Retry`        | `Received`, `Failure`, `Revoked`, `Rejected`                                 |
| `Requeued`     | `Received`, `Revoked`, `Rejected`                                            |
| `Progress`     | `Progress`, `Success`, `Failure`, `Revoked`, `Rejected`                      |
| Terminal state | No different state                                                           |

Source: [TaskState.cs](../../src/DotCelery.Abstractions/Models/TaskState.cs) and
[TaskStateValidator.cs](../../src/DotCelery.Abstractions/Models/TaskStateValidator.cs).

For a complete example, follow [Run your first task](../tutorials/first-task.md).
For redelivery and repeated effects, read [Delivery and retries](../explanation/delivery-and-retries.md).

## Stored failure details

`WorkerOptions.ResultExceptionDetail` defaults to `Message`, which stores the
exception type and message. `TypeOnly` omits the message, and `Full` adds the
stack trace. `MaxExceptionMessageLength` caps each message, and
`ExceptionMessageRedactor` can replace or omit it. The stored chain contains
at most five exceptions. `DeadLetterOptions.IncludeStackTrace` separately
controls stack traces in dead-letter records and defaults to `false`.

## Output retention

`Signature.StoreResult` defaults to `true`. With `false`, a successful task still
records its status and publication checkpoints. The result backend, inbox,
success signal and post-run signal omit the output. This setting does not remove
task inputs, progress reports or failure details. Canvas rejects the setting on
intermediate chain steps and signatures with a success link before publishing
the workflow. Those continuations need the output to recover after a restart.

Upgrade workers before relying on output suppression. Earlier workers ignore
the new optional message field.

## Queued signals

When using `UseQueuedSignalDispatch`, built-in signals write stable names such
as `task-success`. Set `SignalTypeRegistry.WriteLegacyTypeNames = true` on the
registry registered as a singleton while older consumers share the queue, then
turn it off after upgrading those consumers. Current consumers can read legacy
names for built-in and explicitly registered signal types.

Failure and retry signals use a versioned error record. The built-in worker
applies its result redaction policy before queueing. The record carries at most
1,024 message characters and omits stack traces, inner exceptions and runtime
metadata. Consumers receive a `TaskExecutionException` and also accept the
message field from older error records. Inline handlers receive the original
exception on the first attempt. Recovery uses the recorded diagnostic message.

Register the same stable name and serializer metadata for a custom signal in
each producer and consumer before they start.

```csharp
var signals = new SignalTypeRegistry();
signals.Register("order-settled", MyJsonContext.Default.OrderSettledSignal);
builder.Services.AddSingleton(signals);
```

Existing inline signal handlers can continue using their typed registrations.
