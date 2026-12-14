# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [1.4.0] - 2026-12-14

### Added
- Workers save publication checkpoints with task results. When the same delivery returns, the worker can resume unfinished signals, retries, chain steps, and callbacks without running the task body again. Recovery requires retaining the result and adds a lookup before execution.

### Changed
- Queued failure and retry signals carry a versioned error message limited to 1,024 characters. Workers apply result redaction before enqueueing. Consumers receive a `TaskExecutionException` and can still read older messages.
- A failed retry signal enqueue now defers retry scheduling until the signal can be queued.
- Updated NuGet dependencies, including Microsoft.Extensions 11, Npgsql 11, and Microsoft.Data.SqlClient 8. Runtime packages still target .NET 10 and .NET 11.
- Building the dashboard from source now requires Node.js 26 or later. The NuGet package still includes the built dashboard and runs without Node.js.

### Fixed
- Canvas honors `StoreResult = false` for successful output in the result backend, inbox, success signal, and post-run signal. Task state remains available. Canvas rejects this setting on intermediate chain steps and signatures with success links because those continuations need the output.
- A chain that fails, is rejected, or is revoked before its last step now counts as one failed chord member, allowing the callback to run after the remaining members finish.
- Workers recheck expiry after prefetch and before invocation. Validated unknown tasks and tracked expired tasks reach `Rejected` so clients can stop waiting.
- With `UseDelayQueue` disabled, delayed retries go through the broker with an ETA even when a delay store is registered. An independent broker timeout during callback publication no longer stops a worker slot.
- Parallel .NET builds share one dashboard build, avoiding concurrent Vite writes.

### Upgrade notes
- Upgrade queued signal consumers before producers, and upgrade all workers before relying on output suppression. Older workers ignore the new message field.
- Keep tasks and callbacks idempotent. A crash before a checkpoint can repeat a publication. See [delivery and retries](docs/explanation/delivery-and-retries.md#recover-publication-after-a-crash).

## [1.3.0] - 2026-11-18

### Added
- Runtime packages, samples, and tests now target .NET 11 alongside .NET 10. CI exercises both targets, including package consumption and Native AOT.
- Message signing supports overlapping verification keys, key IDs, and verification-only hosts. Producers configure signing through `DotCelery.Core`.
- Dashboard audit events record the authenticated operator, tenant, and target tasks. Hosts can configure the UI's Content Security Policy and framing.

### Changed
- Workers store bounded exception messages without stack traces by default. Full result details and dead-letter stack traces are opt-in.
- Queued signals use stable type names. Existing built-in entries remain readable, and custom queued signal types require explicit registration.
- Message security options validate at startup. Keys shorter than 32 bytes warn during migration, and an enabled message-age check rejects timestamps more than five minutes ahead by default.
- Build and release jobs use central NuGet versions and audit dashboard dependencies. Only the publishing job enters the NuGet environment.

### Fixed
- Dashboard search and bulk filters have bounded scans, dashboard responses carry security headers, and SignalR task watches have per-connection limits.
- Dashboard endpoint mapping uses the configured prefix by default, and bulk action previews bound concurrent task record lookups.
- Redis scans beyond the first page of pending deliveries, cancels execution on claim loss, and reports claim renewal failures. RabbitMQ closes consumer channels asynchronously.
- Beat snapshots tolerate concurrent schedule edits, flush local state before replacing it, and report unreadable state. MongoDB warns when using its development connection string outside development.
- SQL identifiers with a trailing newline are rejected.

## [1.2.1] - 2026-10-28

### Added
- `HistoricalDataOptions.MaxQueryRange` (30 days) and `MaxQuerySnapshots` (100,000) bound dashboard history queries; over-budget requests are rejected instead of scanning unbounded data
- `ISagaStore.GetRecoveryBatchAsync` exposes bounded recovery pages to custom saga stores

### Changed
- Partition locks are renewed as leases while a task runs; `PartitionOptions.LockTimeout` now bounds lease expiry rather than total execution time. Losing a lease cancels the task token and prevents successful completion
- A globally configured partition, overlap, or inbox filter now resolves its required store at startup, and a filter that cannot be constructed fails the execution instead of being silently skipped
- Inbox and outbox documentation now states at-least-once delivery instead of exactly-once processing

### Fixed
- Unreadable task payloads are rejected and dead-lettered without redelivery: invalid JSON, disallowed or unregistered types, and missing JSON metadata surface as `JsonException`
- Redis and RabbitMQ settle only the current delivery; a stale receipt after redelivery, reconnect, or ownership transfer is rejected instead of acknowledging another consumer's delivery, and Redis removes consumer metadata once its pending entries are gone
- Saga recovery scans executing and compensating sagas in bounded pages and rotates offsets, so sagas beyond the first page are no longer starved; already published or claimed work is skipped
- Dashboard history endpoints return `400` for reversed ranges or ranges beyond `MaxQueryRange`, and a query exceeding `MaxQuerySnapshots` fails without returning partial aggregates

## [1.2.0] - 2026-10-24

### Added
- `ICeleryClient.GetStateAsync` and `AsyncResult.GetStateAsync` read a task's state before a result is stored
- `TaskSubmissionException` exposes the task ID assigned when publication fails ambiguously
- `RedisBrokerOptions.DeadLetterStreamPrefix` names the operator quarantine streams that receive unreadable entries
- Multi-tenancy can require authenticated isolation: `MultiTenancyOptions.RequireAuthenticatedTenants`, per-tenant `MessageSecurityOptions.TenantSigningKeys`, `TenantStorageScope`, `TenantContext.SetTenant`, and `DashboardOptions.TenantIdClaimType`
- `IInboxOutcomeStore`, batch callback publication (`IBatchStore.CompleteCallbackAsync`, `GetPendingCallbacksAsync`), and saga dispatch and advancement (`ISagaStore.TryClaimStepDispatchAsync`, `CompleteStepDispatchAsync`, `TryAdvanceStepAsync`, `ISagaOrchestrator.ContinueStepAsync`) let custom stores recover interrupted publications
- Migration guides for Hangfire, Quartz.NET, Coravel and hosted services, and MassTransit/NServiceBus, with a compatibility reference for contracts that do not transfer

### Changed
- Enabled multi-tenancy defaults to authenticated isolation: independent signing keys, explicit tenant queues, scoped built-in stores, and authenticated dashboard tenant claims. Existing deployments require configuration and data migration; trusted metadata-only routing can opt out with `RequireAuthenticatedTenants = false`
- Custom batch and saga stores must implement the new publication claim/checkpoint/recovery methods, including identity-checked `ISagaStore.TryAdvanceStepAsync`; custom orchestrators must implement `ISagaOrchestrator.ContinueStepAsync`; custom inbox stores can implement `IInboxOutcomeStore` to retain recovery outcomes

### Fixed
- Saga success replay advances only its named completed step using an atomic version check, including replay after success dispatch but before the signal checkpoint
- Inbox records retain successful outcomes and publication checkpoints through the deduplication period, allowing recovery after the public result expires
- Critical workflow signal failures remain retryable; chord callbacks and saga execution/compensation publications recover from expired claims using stable task IDs, and duplicate saga completion cannot advance an unfinished step
- Redis atomically quarantines unreadable stream entries before acknowledging or deleting them; failed quarantine writes leave the original entry pending
- Beat renews leadership during publication and stores shared cursors and pending occurrences when storage is registered
- Task submissions write Pending before publication; ambiguous broker failures expose the assigned ID through `TaskSubmissionException`
- Scheduled cancellation requires a revocation store and records the revocation before removing the delayed entry, so a concurrently dispatched task cannot run; terminal state updates create a result, completing result waits for cancellation and failure
- Overlapping-task filters renew the execution lease while the task runs and requeue an overlapped delivery; a skipped execution no longer stores `Started` or runs `TaskPreRun`
- Delayed messages stay claimed for retry when their retry write fails, instead of being completed and lost
- Dead-letter serialization failures propagate instead of settling the delivery with an empty original message
- Signed custom-broker deliveries without original body bytes are rejected, and dashboard rejection text follows exception sanitization settings

## [1.1.0] - 2026-10-23

### Added
- `DotCelery.Abstractions` is a new package holding the interfaces, models, options, and JSON contracts; `DotCelery.Core` keeps the implementations and references it
- `TaskMessageFactory` is the single construction path for task messages and follow-ups, so a chain step or linked callback keeps its root, parent, tenant, and partition
- `AddTenantRouting()` registers tenant queue routing without a provider package, replacing `AddMultiTenancy()`
- `MessageBrokerCapabilities.HoldsRequeuedMessagesUntilEta` and `RejectsStaleSettlements` state what a broker guarantees, and every bundled broker declares them
- The worker warns at startup when signing, the task allowlist, or tenant validation is disabled, and refuses a multi-tenancy configuration that validates tenants without listing any
- Registration-parity tests hold every provider to the same 14 store registrations and resolve every store interface in memory
- `samples/DotCelery.CanvasExample` sends a chain, a group, a chord with a callback, and a nested canvas end to end
- `RetryPolicy` returns redesigned: constant or exponential backoff with jitter and retryable/non-retryable exception lists, set per task with `[Retry]` or worker-wide with `ResilienceOptions.DefaultRetryPolicy`; a requested retry without an explicit countdown uses the computed backoff, and `UseResilience()` with `AutoRetryOnFailure` turns a retryable failure into a retry instead of a failure

### Changed
- Dashboard REST endpoints require an explicit `/api/v1/` URL and advertise supported versions through ASP.NET API Versioning; unversioned routes are no longer accepted
- Dashboard refreshes fetch only data for the active view, cache task filter lists for one minute, render independent responses immediately, and show polling suspension while dialogs are open
- The dashboard uses React, TypeScript, Tailwind CSS, and Vite while retaining embedded assets, configurable URL prefixes, polling, filters, and capability-aware task operations; building from source now requires Node.js 24.3 or later
- Schema-version and payload-size validation apply to every worker message without `UseMessageSecurity()`; message signing, the task allowlist, and tenant rejection stay opt-in
- `CeleryWorkerService` delegates settlement, follow-up publishing, ETA waiting, retry scheduling, and circuit handling to internal collaborators; its public surface is unchanged
- The in-memory, Redis, and SQS brokers refuse a settlement whose consumer no longer owns the delivery; the in-memory broker also honors cancellation and settles a requeue only after the returned copy is written
- SQS tracks the ownership of every delivered message, not only the ones whose visibility it renews

### Removed
- The unused `RetryPolicy` and `ResilienceOptions`
- The milestone-named registrations `AddInMemoryHighPriorityFeatures`, `AddRedisHighPriorityFeatures`, `AddMongoHighPriorityFeatures`, `AddInMemoryAdvancedPatterns`, `UseAdvancedPatternFilters`, and `AddMultiTenancy`; register the stores explicitly and use `AddTenantRouting()` for tenant routing

### Fixed
- Dashboard mutation completions preserve newer navigation and dialogs, task selection waits for results matching the active filters, and terminal task details stop showing cancellation as pending
- The worker clamps the publisher-supplied `MaxRetries` to `ResilienceOptions.MaxRetriesLimit` (default 100), so a message can no longer request an unbounded number of retries
- RabbitMQ serializes channel operations; failed settlement retains delivery ownership for retry
- Worker heartbeats and revocation subscriptions recover after backend outages; pending revocations expire with storage retention
- Soft timeouts await execution after cancellation, preventing overlapping retries and observing late failures; task cancellation remains cooperative
- Chain steps and linked callbacks retain tenant and partition identifiers; failed dead-letter writes preserve the original delivery
- Poison signals are archived before removal, with bounded retries across restarts (`StorageStoreOptions.SignalMaxAttempts`, default 5) and failed-message retention (`SignalFailedRetention`, default 7 days) in the prefixed `signals.failed` collection
- RabbitMQ, Redis, and SQS enforce receive size limits before deserialization; SQS verifies signatures first and stops tracking settled deliveries
- Redis stream acknowledgement and deletion are atomic; MongoDB duplicate-key retries are bounded; compiled task invokers distinguish registrations by their input and output types
- Circuit breaker and kill switch deadlines use the injected clock and recover on state checks; timers from previous trips cannot shorten a new recovery period
- The Demo sample's long-running scenario no longer throws when standard input is redirected, so it can run non-interactively

## [1.0.0] - 2026-10-19

### Added
- `WorkerOptions.InfrastructureFailureRequeueDelay` sets how long the worker waits before returning a message to the broker after an infrastructure failure
- `DotCelery.Storage.Sql`: tables, columns, indexes, and sequences defined in code; migrations as schema operations; and `SqlMigrator`, which applies versioned migrations when the host starts, under a database lock, and records them with checksums of their operations in a `dotcelery_migrations` table. SQL text lives only in each database's dialect
- `SqlMigrator.GenerateScript()` produces a re-runnable SQL script for databases where schema changes are applied by hand
- `AddPostgres...` registration methods for every PostgreSQL store; each also registers the store's migrations
- Storage primitives in `DotCelery.Core.Storage` (`IStorageProvider` with documents, leases, queues, counters, and notifications), an in-memory provider, and conformance tests that every provider runs; stores will be rebuilt on these primitives
- PostgreSQL provider of the storage primitives (`AddPostgresStorage`), implemented once in `DotCelery.Storage.Sql` with the PostgreSQL dialect and LISTEN/NOTIFY notifications; every one of its statements is checked against the migrated schema in tests
- Every store (results, batches, sagas, dead letters, queue metrics, historical metrics, delayed messages, outbox, inbox, signals, revocations, partition locks, execution tracking, and rate limiting) is built once in `DotCelery.Core.Storage.Stores` on the storage primitives, and runs the same conformance tests on the in-memory and PostgreSQL providers
- `StorageStoreOptions` for those stores: claim timeout, outbox retries, retention, result expiry, revocation and result polling, and a `Prefix` that keeps applications sharing storage apart
- `AddInMemoryDeadLetterStore` and `AddInMemoryHistoricalDataStore`
- Redis provider of the storage primitives (`AddRedisStorage`, `RedisStorageOptions`): each operation is a Lua script on keys that share one hash tag, expiry follows the application clock, notifications use pub/sub, and every store shares one connection per connection string
- `AddRedis...` registration methods for every store
- MongoDB provider of the storage primitives (`AddMongoStorage`, `MongoStorageOptions`): conditional updates and unique indexes for versions, leases, claims, and counters, pipeline updates for rate limit windows, and notifications through a capped collection read with tailable cursors, so no replica set is needed; every store shares one client per connection string
- `AddMongo...` registration methods for every store
- SQL Server backend (`DotCelery.Backend.SqlServer`): a dialect of `DotCelery.Storage.Sql` with the same storage tables and migrations as PostgreSQL, `UseSqlServer` and `AddSqlServer...` registration methods for every store, and migrations under `sp_getapplock`; every statement is checked against the migrated schema in tests. It has no notifications, so stores poll
- `SqlExecutor` retries an operation a dialect reports as safely retryable, such as a SQL Server deadlock victim, and reports a command cancelled by the caller as `OperationCanceledException` for every driver
- `StoragePurgeService` deletes expired storage entries every `StorageStoreOptions.PurgeInterval`; `AddInMemoryStorage` and `AddPostgresStorage` register it
- `ITransactionalStorage`: a provider can write store records in a transaction the caller owns. `OutboxStore.StoreAsync` and `InboxStore.MarkProcessedAsync` write in the caller's transaction when one is given, so the record commits or rolls back with the caller's other changes; a provider that cannot write in the given transaction refuses the record instead of storing it outside the transaction. The PostgreSQL and SQL Server providers implement it
- `IRevocationStore.GetRevocationsAsync` returns revoked tasks with their options and revocation time, so workers can restore them at startup
- `ITransactionalStorage.RunInTransactionAsync` runs store writes in a transaction the storage starts, commits, and rolls back, and `OutcomeRecorder` uses it to store a task result and mark the message processed in the inbox together. `TaskExecutor` records every outcome through it, so with inbox deduplication and a result backend and inbox store that share a transactional storage (PostgreSQL or SQL Server), a message is marked processed exactly when its result is stored: a worker that stops after the transaction commits does not run the task again, and one that stops before leaves nothing behind
- `RabbitMQBrokerOptions.ReconnectDelay` sets how long the broker waits before rebuilding its channel and consumers after the connection is lost
- `BeatOptions.PersistState` and `StatePath` remember when each schedule entry last ran, so a restarted scheduler resumes the schedule, and `RunMissedOnStartup` decides whether a run missed while the scheduler was stopped is run once at startup or skipped
- The Beat scheduler elects one scheduler per `BeatOptions.SchedulerName` among the ones sharing the configured storage (through its lease store), so several instances no longer run the same schedule; without storage every scheduler runs it, and a warning says so
- Batch completion callbacks: the worker that settles the last task of a batch publishes its `OnComplete` task once, however the batch finished, with the input given when the batch was created and the batch ID on the message. `Batch.Callback` carries the callback and `CallbackDispatchedAt` records the claim, with `IBatchStore.TryClaimCallbackAsync` and `ReleaseCallbackClaimAsync` claiming it, so a batch whose last tasks settle at the same time runs its callback once
- Canvas execution: `ICanvasClient` (`AddCanvasClient()`) sends chains, groups, and chords, and `TaskExecutor`/`CeleryWorkerService` run them. A chain travels with its first task's message (`TaskMessage.Chain`, `ChainStep`), and the worker that runs a step publishes the next one with the step's result as its input before acknowledging, so the chain continues without a scheduler or stored workflow and a failure stops it. A chord is a group tracked as a batch whose completion callback is its body
- `Signature.GetInput()` exposes the typed input of `Signature<TTask, ...>`, which the canvas client serializes into `Args` before sending
- `MessageSecurityOptions.MaxMessageAge` refuses signed messages older than the configured age (`MessageValidationError.MessageExpired`); it narrows the window a captured signed message can be replayed in, and messages it refuses are dead-lettered rather than run
- The client and the worker record the metrics that `DotCelery.Telemetry` defines: sends, receives, completions with duration, retries, queue time, and tasks in progress, through `DotCeleryMetrics` in `DotCelery.Core` (the telemetry package re-exports it, so `AddDotCeleryInstrumentation()` still registers the same `DotCelery` meter)
- `AddSagaSupport()` registers the saga orchestrator (`ISagaOrchestrator`) and the completion handlers that advance and compensate sagas, so sagas can be started through the public API
- The default `JsonMessageSerializer` reads `JsonMessageSerializerOptions` from dependency injection, so the serializer options, including the deserialization type allowlist, can be configured with `services.Configure<JsonMessageSerializerOptions>(...)`; its properties are settable for that
- Canvas callbacks run: a task that succeeds publishes its `Signature.Link` with the task's result as the callback's input, and a task that fails publishes its `Signature.LinkError` with a `TaskErrorInfo` payload (the failed task's ID, name, and error). The callbacks travel on the message like chain steps, each step's callbacks travel with it, and a message is settled only once its callback is published
- The worker's circuit breakers gate consumption: while a queue's circuit is open, or the global one after failures that affected every queue, the queue's messages are returned to the broker instead of being run. Infrastructure failures feed the queue breaker and the global one, and a successful task clears the queue's failure count; task failures are left to retries and never stop a queue
- The worker registers itself with an `IWorkerRegistry` when one is registered — the dashboard registers one — and heartbeats its live active and processed task counts every `WorkerOptions.WorkerHeartbeatInterval`, unregistering on stop. `WorkerActivity` counts the work the heartbeat reports
- The dashboard serves real data through built-in providers: queue statistics from the `IQueueMetrics` store, task lists, state counts, and task names from a task record store written from task signals (`TaskRecordStore`, on the storage primitives, expiring after `DashboardOptions.TaskRecordRetention`), and metrics from the historical data store or computed live from the task records. An application no longer implements `IQueueStatsProvider`, `ITaskQueryProvider`, or `IMetricsProvider` itself; the dashboard API and hub serve these without any custom providers
- `DashboardMetricsCollector` records per-queue success and failure deltas into `IHistoricalDataStore` every `DashboardOptions.MetricsSnapshotInterval` and applies its retention hourly, so a dashboard's metrics survive the task record retention
- The dashboard raises its SignalR notifications: task signals record the task and push `TaskStateChanged` and `OverviewChanged`, and `DashboardWorkerMonitor` announces worker status changes and marks workers that missed `DashboardOptions.WorkerOfflineTimeout` unresponsive and then removes them
- `TaskSummary` is part of the source-generated JSON context, so task records serialize without reflection
- State-changing dashboard API requests must carry the dashboard request header (`X-DotCelery-Dashboard`, which the bundled UI sends and script clients set) and, when they carry an `Origin`, come from the dashboard's own origin or one of `DashboardOptions.AllowedOrigins`; `DashboardOptions.VerifyRequestOrigin` turns the check off
- `DashboardOptions.MaxBulkOperationSize` caps how many tasks one bulk operation may affect: a request with more explicit task IDs is refused, and a filter resolves at most that many. Task paging is clamped into `1..DashboardOptions.PageSize` with a bounded offset
- `RabbitMQBrokerOptions.QueueArguments` sets the arguments the broker declares its queues with — the queue type (quorum), a broker-level dead-letter exchange and routing key, a message TTL, a maximum length, the overflow policy, or any other broker argument — defaulting to a priority queue (`x-max-priority: 10`); `RabbitMQBrokerOptions.DurableQueues` still sets durability
- `WorkerOptions.MaxEtaWait` bounds how long a worker waits on a message whose ETA is still ahead when no delay store is configured
- `IBrokerCapabilities`: a broker declares what it guarantees beyond the delivery contract — priority delivery, native delayed delivery, redelivery of a message whose consumer stopped, and the maximum message size it accepts — so a caller can check its requirements instead of discovering the difference in production. The in-memory, RabbitMQ, and Redis brokers declare theirs
- `DotCelery.Broker.Sqs`: an Amazon SQS broker (`UseSqs(...)`) that maps a queue to an SQS queue, publishes a scheduled message with a delivery delay (SQS holds at most 15 minutes; the remainder is waited out by the worker), keeps a message being processed invisible so a task that runs long is not delivered twice, and holds a returned message hidden until its ETA. A rejected message is deleted, since dead-lettering is the queue's redrive policy. It declares its capabilities (native delay, redelivery, a 256 KiB message limit) and runs the broker contract suite against LocalStack
- A broker contract test suite runs against every broker (the in-memory broker in the unit suite, RabbitMQ and Redis against containers): message fields round-trip, delivery is addressed, settlement settles, rejection discards or redelivers, an unsettled message comes back when its consumer stops, priority is honored where the broker claims it, and concurrent publishes all arrive once
- Canvases nest: a group's member may be a chain (sent with its first task and its remaining steps, so it runs in order) or another group (flattened into its members), and a chord's header may hold chains and nested groups too. A chain member completes with its last step, so `GroupResult.TaskIds` and a chord's batch hold that step, and a chord over chains runs its callback once every chain finished
- `WorkerRegistry`: the worker registry on the storage primitives, so the workers and the dashboard of a deployment share one wherever they share storage. It registers, heartbeats, unregisters, lists, gets, and cleans up workers the way the in-process registry does, and a worker's record expires after `StorageStoreOptions.WorkerRetention` without a heartbeat, so a worker that stops without unregistering stops being listed even when no dashboard cleans up. `AddRedisWorkerRegistry`, `AddPostgresWorkerRegistry`, `AddSqlServerWorkerRegistry`, `AddMongoWorkerRegistry`, and `AddInMemoryWorkerRegistry` register it, and it runs the same conformance tests as the in-process registry on every provider
- The dashboard's queue statistics count the consumers of each queue from the worker registry — the online workers whose registered queues contain it — so the queue panel's consumer count is no longer always zero; a queue no online worker lists keeps the count the queue metrics store reports
- `WorkerInfo` and `WorkerStatus` are part of the source-generated JSON context, so registry records serialize without reflection
- A source generator in `DotCelery.Analyzers` registers the tasks an assembly defines: it emits an internal `DotCelery.Generated.DotCeleryTasks.RegisterTasks()` extension that calls the new `AddTask<TTask>(string)` for each task with a typed reference to its static `TaskName`, so no name is read through reflection. `DotCeleryBuilder.TaskRegistrations` exposes each type with the name it routes by, `AddTask<TTask>()` records the name too, and `AddTasksFromAssembly` stays for the reflective scan
- The same generator emits a typed `ITaskInvoker` adapter for each task, and the registration attaches it to the task: the adapter casts to the task and its input and calls `ExecuteAsync` directly, so a task is not invoked through `Expression.Compile`. `AddTask<TTask>(string, ITaskInvoker)` carries the adapter, `TaskTypeRegistration.Invoker` and `TaskRegistration.Invoker` expose it, and a task with two task interfaces keeps the compiled invoker, since the registry's choice of input type cannot be known at generation time
- The brokers record what they publish in the queue metrics store, so a queue's waiting count follows the messages in it: `InMemoryBroker`, `RabbitMQBroker`, `RedisBroker`, and `SqsBroker` take an optional `IQueueMetrics`, as they take their other collaborators, and record the enqueue once the message is in the queue. The record never fails a publish — a metrics store that is down must not read as a send that failed — and `QueueMetricsExtensions.RecordEnqueueAsync` is what a custom broker records with
- The source-generated registration records each task's input and output types, so `TaskTypeRegistration` and `TaskRegistry` take them from the generator instead of inspecting the task's interfaces; a registration without them, such as the reflective scan or a manual one, resolves them as before
- The generator emits a typed signature helper for each task with a known input — `Email(input)` returns `Signature<EmailTask, EmailInput, EmailResult>` — named after the task type without its `Task` suffix and falling back to the flattened type name when that name is ambiguous or reserved, so canvas code does not spell out the type arguments
- `DotCelery.Core`, `DotCelery.Worker`, `DotCelery.Client`, `DotCelery.Broker.InMemory`, and `DotCelery.Backend.InMemory` are `IsAotCompatible` and compile without AOT or trim warnings. A Native AOT application registers its tasks through the source generator, so a task is invoked by its generated adapter, and a task registered without one is refused with a clear error when the runtime cannot compile a delegate instead of attempting `Expression.Compile`. The dashboard and the driver-based providers are not covered by this verification
- `JsonMessageSerializerOptions.Context` names the application's source-generated `JsonSerializerContext`, which serializes its task inputs and results; DotCelery's own model types keep coming from `DotCeleryJsonContext`, so the application registers only its own payload types. A payload type that neither context registers is an error rather than a reflection fallback, and the deserialization allowlist still decides whether it may be deserialized
- The storage stores' records serialize through generated contexts — `StoreJsonContext` for the records no other context registers (task results and metric snapshots) and `DotCeleryJsonContext` for batches, sagas, and dead letters — so they round-trip under Native AOT without reflection. A record that holds arbitrary objects, such as a saga step result or task-result metadata, still falls back to reflection, which a Native AOT application does not provide
- `samples/DotCelery.AotSmoke` publishes with `PublishAot` and runs a task through the generated registration end to end; `just aot-smoke` and CI publish it for the host platform and run it
- `AddTasksFromAssembly`, `UsePreventOverlapping`, and `UseQueuedSignalDispatch` carry `RequiresUnreferencedCode`, and the latter three also `RequiresDynamicCode`, so an AOT or trimmed build warns when it uses a path that needs reflection
- The packaging and release workflows restore the packed packages from the local feed into a console app and run a task end to end, so a package with a missing dependency or without its analyzer assets fails before it is published; the release gate also runs the generated-task tests and the Native AOT smoke test, and the installation docs list every package, including `DotCelery.Analyzers`
- Every shipped library tracks its public surface with `Microsoft.CodeAnalysis.PublicApiAnalyzers`: `PublicAPI.Shipped.txt` and `PublicAPI.Unshipped.txt` record every package's API, so an accidental addition, removal, or signature change fails the build until it is declared. `just api-format` declares an intentional change, and the initial baseline covers all 19 packages, including the members the JSON source generator adds to `DotCeleryJsonContext`
- The README has a production checklist covering durable providers and migrations, the shared worker registry and dashboard access, message security and retention, dead letters, observability, Beat election and state, cooperative time limits, AOT scope, and versioning
- The release verifies that the packed package set matches `eng/packages.txt`, so a package that stops shipping, or one that unexpectedly ships, fails before anything is published

### Changed
- PostgreSQL stores no longer create their tables on first use; run migrations first (automatic with a generic host)
- PostgreSQL stores share one data source (connection pool) per connection string; `IPostgresDataSourceProvider` is a required constructor parameter
- Graceful shutdown stops taking messages first, returns prefetched messages to the broker, and closes the broker consumer only after every in-flight message is settled
- The worker stops with an error when the broker ends the message stream unexpectedly, instead of running without a consumer
- The Redis broker reads again immediately while messages are available; `RedisBrokerOptions.BlockTimeout` applies only after a read returns nothing
- The in-memory and PostgreSQL registrations of every store use the stores built on the storage primitives. `UsePostgres` and every `AddPostgres...` method take `PostgresStorageOptions`, and data moves from per-store tables to the storage tables
- The Redis result backend and stores use the stores built on the storage primitives. `UseRedis` and every `AddRedis...` method take `RedisStorageOptions`, and data moves to new keys under `RedisStorageOptions.KeyPrefix`
- The MongoDB result backend and stores use the stores built on the storage primitives. `UseMongo` and every `AddMongo...` method take `MongoStorageOptions`, and data moves to new collections under `MongoStorageOptions.CollectionPrefix`
- Waiting for a result returns only a final result (success, failure, revoked, or rejected); a stored retry no longer ends the wait
- Task state updates never replace a final state, and the metadata passed with a state update is not stored
- Snapshots of historical metrics with the same timestamp but different task names are both kept
- In-memory revocation subscribers no longer receive revocations made before they subscribed, as with the other providers
- `RevocationManager` restores the options of revocations that exist when a worker starts, instead of default options
- `Signature` no longer serializes its derived properties (`HasLink`, `IsScheduled`, `EffectiveEta`, and the like), so a signature carried on a message holds only its inputs
- The worker stores a successful task's result and its inbox record in one storage transaction when the stores share a transactional provider, and stores the result before the record otherwise, so a failure between them leaves the message to be processed again instead of marked without a result. A failure to write the record is no longer logged and ignored: the message is returned to the broker
- Security validation runs when the worker receives a message, before the task input is deserialized and before the task is recorded as started, instead of in a task filter that ran after both. A refused message is stored in the dead letter queue and acknowledged without being recorded as a task result
- The dashboard middleware serves the UI page only for its own paths: API and hub paths under its prefix pass through to their endpoints, and the prefix counts only as a whole path segment, so `/celeryjs` is not the dashboard. Running the middleware before routing no longer shadows the API, and the `UseWhen` workaround is not needed
- `DashboardDataService` prefers the dashboard's built-in providers and falls back to a broker or backend that implements the optional provider interfaces
- A message that arrives before its ETA waits in a worker task slot when no delay store is configured, instead of holding the intake loop for up to five seconds, so other queues keep flowing while it waits; when the wait covers the ETA the task runs without a round trip through the broker, and a message that expires while waiting is dead-lettered. Task receive and queue-time metrics are now recorded when a message starts processing, so a message waiting on its ETA is not counted again on every redelivery
- The broker contract accepts at-least-once duplicates when several messages are published at once (standard SQS may deliver a message twice) and carries a past ETA in the field-preservation case, since a broker with native delay holds a message with a future one
- The in-memory broker models what the other brokers do, so tests that use it exercise realistic behavior: a delivered message is what its serialized payload says, an unsettled message whose consumer stops is delivered again, and an acknowledged or rejected message is settled. It delivers in publish order and holds no message until its ETA, which its declared capabilities say
- `Signature` is a canvas primitive: it derives from `CanvasPrimitive`, its `Type` is `CanvasType.Signature` (not serialized, so a signature carried on a message still holds only its inputs), and it yields itself from `GetSignatures()`, so a signature, a chain, and a group can be mixed in one `Group`. The `Group(IEnumerable<Signature>)`, `Group(params ReadOnlySpan<Signature>)`, and `Group.And(Signature)` overloads are gone, subsumed by their `CanvasPrimitive` counterparts. Sending a group or a chord whose members are chains or nested groups no longer throws `NotSupportedException`; a chord that is a member of a group still does
- `AddDotCeleryDashboard` registers its in-process `InMemoryWorkerRegistry` only when the application has not registered a registry, so a shared one registered by a provider is used whichever order the two registrations happen in
- The worker's task registry is built from the names recorded with the task registrations instead of resolving each type's static `TaskName` through reflection
- A task is invoked through the typed adapter its registration carries, and only a registration without one (a reflective scan or a manual `TaskRegistry.Register`) falls back to compiling an expression delegate
- Recording an enqueue is the broker's job: an application no longer calls `IQueueMetrics.RecordEnqueuedAsync` for what the broker publishes, which would count a message twice. The method stays for a queue filled outside a broker, and its documentation says so
- `Group.Then` builds a chord, as `WithCallback` does, instead of a chain whose first step was an internal group placeholder that the client published as a `__group__` task no worker could run; the placeholder is gone
- Task records are indexed by task name as well as by state: every write stores the record and an entry in a name index that expires with it, so listing by name reads the records of that name instead of scanning the retained ones — a name whose records were older than the newest thousand updates is no longer missed, and the listing answers in one query per page. Records written before the upgrade appear under their name once they are updated again or expire
- The dashboard's task-name list is kept in a marker per name, written with the record and expiring with it, instead of being read from the newest thousand records, so a name keeps being offered while any of its records is retained
- The dashboard's historical metrics break down by task name: the task signal handler counts what each name settled and how long it took, and `DashboardMetricsCollector` records a per-task snapshot every `DashboardOptions.MetricsSnapshotInterval` next to the per-queue ones, so the metrics panel's per-task view keeps filling after the task records expire. The cumulative totals live in `TaskMetricsStore` on the storage primitives, with a marker per name so the collector lists them without scanning
- `Group` rejects a chord member in both constructors and in `And()` with an `ArgumentException`, so a canvas that cannot run fails where it is built instead of when it is sent; the client keeps its defensive rejection for any other primitive

### Removed
- `AutoCreateTables` from every PostgreSQL store's options
- The unused `DotCelery.Core.Migrations` framework and the Redis and MongoDB migration stores
- The `DotCelery.Build.SqlValidator` tool, which did not validate any SQL in this repository
- `IRevocationStore.GetRevokedTaskIdsAsync`, replaced by `GetRevocationsAsync`, which also returns each revocation's options and time
- The per-store in-memory and PostgreSQL implementations and their options, including `PostgresBackendOptions`, and `InMemoryRateLimiter` from Core
- The per-store Redis implementations and their options, including `RedisBackendOptions`, and `RedisBackendJsonContext`
- The per-store MongoDB implementations and their options, including `MongoBackendOptions`
- `SecurityValidationFilter`, whose validation `UseMessageSecurity()` now performs in the worker before the message reaches the executor

### Fixed
- The inbox keeps a processed message ID for at least `MessageSecurityOptions.MaxMessageAge` when one is configured, so a replay inside the signing window is refused by the inbox even when `StorageStoreOptions.InboxRetention` is shorter
- A historical metrics snapshot is keyed by its queue and task name, so the snapshots a collector records for several queues at one instant are all kept; before, they shared a key and only the last queue of each interval was counted
- The worker no longer drops a message when the result backend, revocation store, rate limiter, or retry publish fails; it returns the message to the broker
- Infrastructure failures after a task succeeds are no longer recorded as task failures
- Tasks interrupted by shutdown are returned to the broker instead of being recorded as failures, and are not requeued while they are still running
- A failed acknowledgement no longer stops a worker processing loop
- Message signing is thread-safe; the shared `HMACSHA256` instance could produce invalid signatures under concurrent use
- The Redis broker keeps consuming after transient errors and recreates a missing consumer group
- An expired message and a message the worker rejects are stored in the dead letter queue instead of being acknowledged silently, when a dead letter store is registered
- Signal handlers dispatched in process are resolved from a scope per dispatch, so scoped handlers are disposed with it instead of living in the root provider
- The tenant context of a task is now visible to the task itself: the executor enters the tenant scope around the task, because a value written to an `AsyncLocal` by `TenantContextFilter` (which runs inside the filter pipeline) never flowed back to its caller. The filter still rejects tasks whose tenant is not allowed and does not enter the scope for them
- The queue metrics waiting count no longer goes negative when tasks start without a recorded enqueue (nothing in the library records enqueues), so the dashboard shows zero instead of a negative queue depth
- Dashboard authorization runs in the authorization stage, before model binding, so a refused request is never bound or executed; it ran as an action filter, after the request body was bound
- The DCEL001 analyzer evaluates `TaskName` through the semantic model: constant names and constant expressions the compiler folds are accepted and compared for duplicate-name detection, instead of being reported as empty, and a name computed at run time is no longer reported
- The Redis broker renews the claims of the deliveries its live consumption is still processing, and only those: a message a stopped consumption left unsettled used to stay pinned by the broker's next consumption (which renewed every pending entry of its consumer), so no one reclaimed it until the process ended
- Starting compensation for a saga whose step failed no longer returns early: the store marks such a saga `Compensating` while its compensation is still to run, which the orchestrator mistook for compensation already underway, so compensated steps were never compensated
- The Redis broker renews the claim on a message it is still processing, every third of `RedisBrokerOptions.ClaimTimeout`, so a task that runs longer than the claim timeout is no longer reclaimed by another consumer and executed twice. A message whose consumer stopped is still reclaimed after the timeout
- The Redis broker deletes a stream entry when it is settled, so a stream stays proportional to the work in flight instead of growing for the lifetime of the queue
- Beat schedules without a previous run no longer evaluate against a baseline that moves with the clock: an interval entry first runs one interval after the scheduler starts, so a schedule shorter than a day no longer runs at startup and one longer than a day no longer never runs, and a new cron entry runs at its next occurrence instead of at startup. An entry whose runs were missed while the scheduler was stopped starts from the next interval or occurrence unless `RunMissedOnStartup` is set
- The RabbitMQ broker acknowledges and rejects a message only on the channel that delivered it, and refuses to settle a message whose channel was lost instead of using another channel, whose tags mean other messages. It owns reconnection rather than competing with the client's automatic recovery: a consume loop rebuilds its channel and consumers after the connection is lost, so the stream pauses across a broker restart instead of ending, and a closed connection is replaced only when the broker connects again
- The Redis broker returns buffered messages to their streams when consumption stops, adds a requeued copy before acknowledging the original, and no longer replaces its connection while reconnecting
- Delayed messages stay in the in-memory and PostgreSQL stores until they are dispatched; a dispatcher that fails or stops mid-batch leaves them to be claimed again
- Outbox messages and signals are claimed, so several dispatchers never handle the same one at once, and one whose dispatcher stops is delivered again after the claim timeout; outbox attempts count only failed publishes
- The PostgreSQL rate limiter no longer fails on every call, and the rate limit window is shared by every worker using the same storage
- Inbox and revocation entries expire, and task execution tracking and partition locks cannot be released by a task that no longer holds them
- Inbox deduplication marks a message as processed once its result is stored, so `UseInboxDeduplication()` no longer lets redelivered messages run again; the filter only skips duplicates and logs a warning when deduplication is enabled without an inbox store registered
- PostgreSQL results larger than 8000 bytes are stored; result notifications carry only the task ID
- The client's `Pending` state no longer makes waiting for a result return before the task finishes, and no longer overwrites a result that is already stored
- Batch completion is atomic, so tasks finishing together are all counted; the PostgreSQL store now finishes batches, and a cancelled batch stays cancelled
- A batch record is created before its tasks are published, so a task that a worker finishes immediately is counted and the batch can finish; a task that fails to publish, and the tasks after it, are recorded as failed so the batch does not wait for tasks that will never report
- PostgreSQL sagas are marked completed and compensated
- Requeueing a dead letter whose original message cannot be read keeps the dead letter instead of dropping it
- A task whose worker stopped counts as running in the queue metrics only until the execution timeout
- Redis: delayed messages stay stored until they are dispatched, outbox messages are claimed, dead letters expire one by one instead of together, saga updates no longer read mismatched property names, batch completion is atomic, and stores no longer open a new connection on every reconnect
- MongoDB: a delayed message is no longer dispatched twice, outbox messages are claimed, inbox and revocation entries expire, batches and sagas are finished, and the client's `Pending` state no longer overwrites a stored result or ends a wait early

### Notes
- Requires .NET 10.0 and C# 14
- The public surface of all 19 packages is frozen in `PublicAPI.Shipped.txt`; an API change that is not declared in an API file fails the build from here on
- Upgrading from 0.1.0 is a re-registration rather than a drop-in change: stores run on the storage primitives with provider-specific options and migrations, task registration comes from the generated `RegisterTasks()` where an assembly defines its tasks, and the canvas primitives, message security, and dashboard providers have their 1.0 shapes
- All 19 packages are published together at 1.0.0, and no package depends on the analyzers

## [0.1.0] - 2026-01-12

### Added

#### Core
- `ITask<TInput, TOutput>` and `ITask<TInput>` interfaces for task definition
- `ITaskContext` providing execution context (TaskId, RetryCount, TenantId, PartitionKey)
- `IMessageBroker` abstraction for message transport
- `IResultBackend` abstraction for result storage
- `ICeleryClient` for task sending and result retrieval
- Canvas workflow primitives: `Chain`, `Group`, `Chord`, `Signature`

#### Brokers
- In-memory broker for testing and development
- RabbitMQ broker with publisher confirms and mandatory routing
- Redis Streams broker with consumer groups

#### Backends
- In-memory backend for testing and development
- Redis backend with sorted sets for delayed messages
- PostgreSQL backend with migrations
- MongoDB backend with TTL indexes

#### Scheduling
- Beat scheduler for periodic task execution
- Self-contained cron parser (5/6/7-field, L/W/# support)
- ETA/Countdown support with delayed message store

#### Enterprise Features
- Task cancellation with pub/sub notifications
- Rate limiting with sliding window algorithm
- Task filters pipeline for cross-cutting concerns
- Task signals/events (PreRun, PostRun, Success, Failure)
- Pattern-based task routing (glob patterns)
- Soft/hard time limits with `SoftTimeLimitExceededException`
- Dead letter queue with configurable handlers
- Batches with completion tracking

#### Reliability
- Kill switch for auto-stop on failure threshold
- Circuit breaker for endpoint-level protection
- Graceful shutdown handler
- Outbox store abstraction and dispatcher
- Inbox store abstraction for message deduplication

#### Workflows
- Saga state machine for long-running processes
- Progress reporting via `IProgressReporter`
- Compensating actions for saga rollback

#### Advanced Patterns
- Partitioned messaging for sequential processing
- `PreventOverlapping` attribute for task deduplication
- Multi-tenancy with `ITenantRouter` and `ITenantContext`
- Queue metrics (WaitingCount, RunningCount, ProcessedCount)

#### Observability
- OpenTelemetry distributed tracing and metric instrument definitions
- Web dashboard with SignalR hub
- Worker registry store with heartbeat tracking

### Notes
- Requires .NET 10.0 and C# 14
- First public release

[Unreleased]: https://github.com/kidoz/dotcelery/compare/v1.4.0...HEAD
[1.4.0]: https://github.com/kidoz/dotcelery/releases/tag/v1.4.0
[1.3.0]: https://github.com/kidoz/dotcelery/releases/tag/v1.3.0
[1.2.1]: https://github.com/kidoz/dotcelery/releases/tag/v1.2.1
[1.2.0]: https://github.com/kidoz/dotcelery/releases/tag/v1.2.0
[1.1.0]: https://github.com/kidoz/dotcelery/releases/tag/v1.1.0
[1.0.0]: https://github.com/kidoz/dotcelery/releases/tag/v1.0.0
[0.1.0]: https://github.com/kidoz/dotcelery/releases/tag/v0.1.0
