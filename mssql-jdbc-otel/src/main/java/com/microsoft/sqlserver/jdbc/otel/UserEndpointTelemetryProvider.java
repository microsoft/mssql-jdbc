/*
 * Microsoft JDBC Driver for SQL Server Copyright(c) Microsoft Corporation All rights reserved. This program is made
 * available under the terms of the MIT License. See the LICENSE file in the project root for more information.
 */
package com.microsoft.sqlserver.jdbc.otel;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import com.microsoft.sqlserver.jdbc.PerformanceActivity;
import com.microsoft.sqlserver.jdbc.PerformanceLogCallback;
import com.microsoft.sqlserver.jdbc.PerformanceLogEvent;
import com.microsoft.sqlserver.jdbc.SQLServerDriver;
import com.microsoft.sqlserver.jdbc.UserOtelSpanAttributeFilters;
import com.microsoft.sqlserver.jdbc.UserOtelTelemetryProvider;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.metrics.Meter;
import io.opentelemetry.api.metrics.MeterProvider;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanBuilder;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.api.trace.TracerProvider;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.propagation.ContextPropagators;
import io.opentelemetry.exporter.otlp.http.metrics.OtlpHttpMetricExporter;
import io.opentelemetry.exporter.otlp.http.trace.OtlpHttpSpanExporter;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.metrics.export.MetricExporter;
import io.opentelemetry.sdk.metrics.export.PeriodicMetricReader;
import io.opentelemetry.sdk.resources.Resource;
import io.opentelemetry.sdk.trace.ReadableSpan;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SpanExporter;
import io.opentelemetry.sdk.trace.samplers.Sampler;


/**
 * Automatic user-owned OTLP/HTTP routing, independent of the global SDK and the legacy performance callback.
 * SDK construction, tree filtering, token providers and export run exclusively on daemon workers. Producer callbacks
 * only capture exception-free immutable events and the caller's SpanContext, and offer them to a bounded lossy queue.
 * Statement root END also performs bounded synchronous SQL masking while callback thread-local SQL is available;
 * raw SQL is never queued. These private SDKs deliberately own this endpoint's meter/tracer providers and transport,
 * independently of application/global SDK configuration; no SDK is installed globally.
 * Admission loss invalidates pending and queued older trees; incomplete trees are never replayed as complete traces.
 * Closing a SQL connection does not close a shared transport. Idle transports expire after five minutes.
 */
public final class UserEndpointTelemetryProvider implements UserOtelTelemetryProvider {
    private static final String SCOPE = "com.microsoft.sqlserver.jdbc";
    private static final int DEFAULT_QUEUE_CAPACITY = 8192;
    private static final int MAX_ENDPOINTS = 32;
    private static final int MAX_TREES = 256;
    private static final int MAX_TREE_EVENTS = 512;
    private static final long IDLE_NANOS = TimeUnit.MINUTES.toNanos(5);
    private static final int TICK_EVENTS = 256;
    private static final long TREE_NANOS = TimeUnit.MINUTES.toNanos(1);
    private static final Duration EXPORT_TIMEOUT = Duration.ofSeconds(3);
    private static final AtomicLong ROUTES = new AtomicLong();
    private static volatile Registry registry;
    private static final ConcurrentHashMap<Integer, Registry> registries = new ConcurrentHashMap<>();

    /** Public no-op constructor for ServiceLoader; no SDK or background work is initialized here. */
    public UserEndpointTelemetryProvider() {}

    @Override
    public PerformanceLogCallback create(Properties options) {
        try {
            Options route = new Options(options);
            Registry current = registry(route.queueCapacity);
            if (route.failOnError) {
                current.initialize(route);
            }
            return new Callback(current, route);
        } catch (Throwable e) {
            TelemetryFailureLogger.rethrowFatal(e);
            if (options != null && Boolean.parseBoolean(options.getProperty("otelTelemetryFailOnError", "false"))) {
                TelemetryFailureLogger.severe("provider route initialization", e);
                throw new IllegalStateException("OpenTelemetry setup failed");
            }
            TelemetryFailureLogger.severe("provider route initialization", e);
            return null;
        }
    }

    /**
     * Drains queued events and requests bounded SDK flushes. Completion is not a collector delivery acknowledgement.
     * This explicit application-lifecycle method may wait; JDBC callbacks never do.
     *
     * @param timeout
     *        total nonnegative wait budget
     * @return whether the drain and SDK flush completed within the budget
     */
    public static boolean forceFlush(Duration timeout) {
        Objects.requireNonNull(timeout, "timeout");
        long nanos = timeout.toNanos();
        if (nanos < 0) {
            throw new IllegalArgumentException("Invalid telemetry wait duration");
        }
        boolean success = true;
        Registry defaultRegistry = registry;
        if (defaultRegistry != null) {
            success &= flushRegistry(defaultRegistry, nanos);
        }
        for (Registry extra : registries.values()) {
            if (extra != defaultRegistry) {
                success &= flushRegistry(extra, nanos);
            }
        }
        return success;
    }

    private static boolean flushRegistry(Registry current, long nanos) {
        if (current == null || current.closed) {
            return true;
        }
        CompletableFuture<Boolean> completion = new CompletableFuture<>();
        long deadline = System.nanoTime() + nanos;
        if (!current.offer(() -> {
            boolean success = true;
            for (Pipeline pipeline : current.endpoints.values()) {
                success &= pipeline.flush(deadline);
            }
            completion.complete(success);
        })) {
            return false;
        }
        try {
            return completion.get(nanos, TimeUnit.NANOSECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException e) {
            return false;
        }
    }

    /**
     * Stops accepting events, discards pending trees, and asynchronously shuts down owned SDKs and credentials.
     * Safe to call repeatedly. Existing callbacks become no-ops; new connections can start a fresh registry.
     */
    public static synchronized void shutdown() {
        Registry defaultRegistry = registry;
        registry = null;
        java.util.List<Registry> toStop = new java.util.ArrayList<>();
        if (defaultRegistry != null) {
            toStop.add(defaultRegistry);
        }
        toStop.addAll(registries.values());
        registries.clear();
        for (Registry current : toStop) {
            current.closed = true;
            current.worker.interrupt();
        }
    }

    private static final class Options {
        final Key key;
        final int level;
        final long id = ROUTES.incrementAndGet();
        final UserOtelSpanAttributeFilters spanAttributeFilters;
        final boolean failOnError;
        final int queueCapacity;
        // Ingestion-worker only: pipeline cached per route; re-resolved after expire() closes it.
        Pipeline pipeline;

        Options(Properties options) {
            ClassLoader loader = Thread.currentThread().getContextClassLoader();
            int interval = Integer.parseInt(options.getProperty("otelMetricExportIntervalSeconds", "60").trim());
            if (interval <= 0) {
                throw new IllegalArgumentException();
            }
            key = new Key(options.getProperty("otelEndpoint"), options.getProperty("otelAccessTokenCallback"),
                    loader == null ? UserEndpointTelemetryProvider.class.getClassLoader() : loader, interval);
            level = Integer.parseInt(options.getProperty("otelLogLevel", "0"));
            if (level < 0 || level > 2 || key.endpoint == null) {
                throw new IllegalArgumentException();
            }
            spanAttributeFilters = UserOtelSpanAttributeFilters.parse(options.getProperty("otelSpanAttributeFilters"));
            failOnError = Boolean.parseBoolean(options.getProperty("otelTelemetryFailOnError", "false"));
            int queueCapacity = Integer.parseInt(options.getProperty("otelQueueCapacity",
                    Integer.toString(DEFAULT_QUEUE_CAPACITY)).trim());
            if (queueCapacity <= 0 || queueCapacity > 1048576) {
                throw new IllegalArgumentException();
            }
            this.queueCapacity = queueCapacity;
        }

        boolean traces(PerformanceLogEvent root, Tree tree) {
            if (level == 0 || (level == 1 && !root.hasException())) {
                return false;
            }
            return spanAttributeFilters.matches(root, tree.events);
        }
    }

    private static final class Key {
        final String endpoint;
        final String callback;
        final ClassLoader loader;
        final int metricExportIntervalSeconds;

        Key(String endpoint, String callback, ClassLoader loader, int metricExportIntervalSeconds) {
            this.endpoint = endpoint;
            this.callback = callback;
            this.loader = loader;
            this.metricExportIntervalSeconds = metricExportIntervalSeconds;
        }

        @Override
        public boolean equals(Object other) {
            if (!(other instanceof Key)) {
                return false;
            }
            Key key = (Key) other;
            return loader == key.loader && metricExportIntervalSeconds == key.metricExportIntervalSeconds
                    && Objects.equals(endpoint, key.endpoint) && Objects.equals(callback, key.callback);
        }

        @Override
        public int hashCode() {
            return Objects.hash(endpoint, callback, System.identityHashCode(loader), metricExportIntervalSeconds);
        }
    }

    private static final class Callback implements PerformanceLogCallback {
        final Registry owner;
        final Options options;

        Callback(Registry owner, Options options) {
            this.owner = owner;
            this.options = options;
        }

        @Override
        public void publish(PerformanceLogEvent event) {
            if (owner.closed || event == null) {
                return;
            }
            if (options.level == 0 && event.getType() == PerformanceLogEvent.Type.START) {
                return; // Level 0 only aggregates metrics from END events.
            }
            try {
                long epoch = owner.lossEpoch.get();
                if (options.level == 0) {
                    // Level 0 only aggregates metrics: no span tree, parent context or query text is ever used.
                    owner.offer(new Ingest(owner, options, event.withoutException(), SpanContext.getInvalid(), null,
                            epoch));
                    return;
                }
                PerformanceLogEvent projected = event.withoutException();
                if (projected.getAttributes().containsKey("db.query.text")) {
                    // This API only replaces nonempty text. Overwrite untrusted enrichment before queueing;
                    // the placeholder is always removed before span policy and never represents captured SQL.
                    projected = projected.withMaskedQueryText("?");
                }
                // Level 1 exports only failed roots (Options.traces), so a successful root's text is never used:
                // skip masking it. Raw SQL is never queued either way.
                String maskedSql = event.getType() == PerformanceLogEvent.Type.END && event.getParentScopeId() == 0
                        && event.getScopeId() == event.getRootScopeId()
                        && event.getActivity() == PerformanceActivity.STATEMENT_INVOCATION
                        && (options.level == 2 || event.hasException()) ? SqlStatementSanitizer
                                .mask(getCurrentUserSql()) : null;
                boolean rootStart = event.getParentScopeId() == 0 && event.getType() == PerformanceLogEvent.Type.START;
                SpanContext parent = rootStart ? Span.current().getSpanContext() : SpanContext.getInvalid();
                owner.offer(new Ingest(owner, options, projected, parent, maskedSql, epoch));
            } catch (Throwable e) {
                TelemetryFailureLogger.rethrowFatal(e);
                owner.lossEpoch.incrementAndGet();
                TelemetryFailureLogger.severe("callback event preparation", e);
                // Optional telemetry must never affect the SQL operation or log event/configuration values.
            }
        }

        @Override
        public void publish(PerformanceActivity activity, int connectionId, long duration, Exception exception) {}

        @Override
        public void publish(PerformanceActivity activity, int connectionId, int statementId, long duration,
                Exception exception) {}
    }

    // One immutable ingestion message per event; it never retains caller Context, baggage or exceptions.
    private static final class Ingest implements Runnable {
        final Registry owner;
        final Options options;
        final PerformanceLogEvent event;
        final SpanContext parent;
        final String maskedSql;
        final long epoch;

        Ingest(Registry owner, Options options, PerformanceLogEvent event, SpanContext parent, String maskedSql,
                long epoch) {
            this.owner = owner;
            this.options = options;
            this.event = event;
            this.parent = parent;
            this.maskedSql = maskedSql;
            this.epoch = epoch;
        }

        @Override
        public void run() {
            owner.accept(options, event, parent, maskedSql, epoch);
        }
    }

    private static final class Registry implements Runnable {
        final ConcurrentLinkedQueue<Runnable> queue = new ConcurrentLinkedQueue<>();
        final AtomicInteger queued = new AtomicInteger();
        final AtomicLong lossEpoch = new AtomicLong();
        // Only the ingestion worker reads/writes the registry, SDK references and buffered trees.
        final Map<Key, Pipeline> endpoints = new LinkedHashMap<>();
        final Map<TreeKey, Tree> trees = new LinkedHashMap<>();
        final Thread worker;
        volatile boolean closed;
        long observedEpoch;
        // Coarse worker clock for pipeline idleness, refreshed every TICK_EVENTS messages and when idle.
        long tick = System.nanoTime();
        int untilTick;
        final int queueCapacity;

        Registry(int queueCapacity) {
            this.queueCapacity = queueCapacity;
            worker = new Thread(this, "mssql-user-otel-ingest-" + queueCapacity);
            worker.setDaemon(true);
            worker.setContextClassLoader(UserEndpointTelemetryProvider.class.getClassLoader());
            worker.start();
        }

        void initialize(Options options) {
            CompletableFuture<Boolean> ready = new CompletableFuture<>();
            if (!offer(() -> {
                try {
                    pipeline(options);
                    ready.complete(true);
                } catch (Throwable failure) {
                    TelemetryFailureLogger.rethrowFatal(failure);
                    TelemetryFailureLogger.severe("SDK initialization", failure);
                    ready.complete(false);
                }
            })) {
                throw new IllegalStateException("OpenTelemetry setup unavailable");
            }
            try {
                if (!ready.get(EXPORT_TIMEOUT.toNanos(), TimeUnit.NANOSECONDS)) {
                    throw new IllegalStateException("OpenTelemetry setup failed");
                }
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("OpenTelemetry setup interrupted");
            } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException failure) {
                throw new IllegalStateException("OpenTelemetry setup unavailable");
            }
        }

        Pipeline pipeline(Options options) {
            Pipeline pipeline = endpoints.get(options.key);
            if (pipeline == null) {
                expire();
                if (endpoints.size() >= MAX_ENDPOINTS) {
                    throw new IllegalStateException("OpenTelemetry endpoint capacity exceeded");
                }
                pipeline = new Pipeline(options.key);
                endpoints.put(options.key, pipeline);
            }
            pipeline.lastUsed = System.nanoTime();
            return pipeline;
        }

        boolean offer(Runnable message) {
            // Producers never wait or lock: a CAS reserves capacity, so contention alone never drops an event.
            if (closed) {
                return false;
            }
            int current;
            do {
                current = queued.get();
                if (current >= queueCapacity) {
                    lossEpoch.incrementAndGet();
                    return false;
                }
            } while (!queued.compareAndSet(current, current + 1));
            queue.offer(message);
            if (closed) {
                // Shutdown raced this reservation. Either the worker's final drain saw the message and released it,
                // or this producer withdraws it here; no queued work or count survives close.
                if (queue.remove(message)) {
                    queued.decrementAndGet();
                }
                return false;
            }
            return true;
        }

        @Override
        public void run() {
            try {
                while (!closed) {
                    Runnable next = queue.poll();
                    if (next != null) {
                        queued.decrementAndGet();
                        if (--untilTick <= 0) {
                            tick = System.nanoTime();
                            untilTick = TICK_EVENTS;
                        }
                        try {
                            next.run();
                        } catch (Throwable e) {
                            TelemetryFailureLogger.rethrowFatal(e);
                            lossEpoch.incrementAndGet();
                            TelemetryFailureLogger.severe("ingestion worker", e);
                        }
                    } else {
                        expire();
                        try {
                            Thread.sleep(10);
                        } catch (InterruptedException e) {
                            if (closed) {
                                break;
                            }
                        }
                    }
                }
            } finally {
                closed = true;
                while (queue.poll() != null) {
                    queued.decrementAndGet();
                }
                trees.clear();
                for (Pipeline pipeline : endpoints.values()) {
                    pipeline.close();
                }
                endpoints.clear();
            }
        }

        void accept(Options options, PerformanceLogEvent event, SpanContext parent, String maskedSql, long epoch) {
            Pipeline pipeline = options.pipeline;
            if (pipeline == null || pipeline.closed) {
                pipeline = pipeline(options);
                options.pipeline = pipeline;
            } else {
                pipeline.lastUsed = tick;
            }
            if (event.getType() == PerformanceLogEvent.Type.END) {
                pipeline.metrics(event);
            }
            if (options.level == 0) {
                return;
            }
            long currentEpoch = lossEpoch.get();
            if (observedEpoch != currentEpoch) {
                trees.clear();
                observedEpoch = currentEpoch;
            }
            if (epoch != currentEpoch) {
                return; // Metrics above are independent of span admission/tree completeness.
            }
            // Connection and statement scope allocators are separate; neither IDs nor callbacks are global tree keys.
            boolean rootStart = event.getType() == PerformanceLogEvent.Type.START && event.getParentScopeId() == 0;
            if (!rootStart && trees.isEmpty()) {
                return;
            }
            TreeKey key = new TreeKey(options.id, event.getStatementId() != 0, event.getRootScopeId());
            if (rootStart) {
                if (trees.size() < MAX_TREES) {
                    trees.put(key, new Tree(parent));
                }
            }
            Tree tree = trees.get(key);
            if (tree == null) {
                return;
            }
            if (event.getType() == PerformanceLogEvent.Type.START) {
                Object parentEntry = event.getParentScopeId() == 0 ? null : tree.starts.get(event.getParentScopeId());
                if (tree.starts.size() >= MAX_TREE_EVENTS || tree.starts.containsKey(event.getScopeId())
                        || (event.getParentScopeId() != 0 && !(parentEntry instanceof PerformanceLogEvent))) {
                    tree.overflow = true;
                } else {
                    tree.starts.put(event.getScopeId(), event);
                }
            }
            if (event.getType() == PerformanceLogEvent.Type.END) {
                Object entry = tree.starts.get(event.getScopeId());
                if (entry instanceof PerformanceLogEvent) {
                    PerformanceLogEvent start = (PerformanceLogEvent) entry;
                    // Replacing the START with the marker keeps starts.size() and records the scope as ended.
                    tree.starts.put(event.getScopeId(), Tree.ENDED);
                    if (start.getParentScopeId() != event.getParentScopeId()
                            || start.getStartEpochNanos() != event.getStartEpochNanos()
                            || start.getActivity() != event.getActivity()) {
                        tree.overflow = true;
                    }
                } else {
                    tree.overflow = true; // Unknown scope or duplicate END.
                }
                if (tree.events.size() < MAX_TREE_EVENTS) {
                    tree.events.add(event);
                } else {
                    tree.overflow = true;
                }
                if (event.getParentScopeId() == 0) {
                    trees.remove(key);
                    if (!tree.overflow && tree.starts.size() == tree.events.size() && epoch == lossEpoch.get()
                            && options.traces(event, tree)) {
                        pipeline.traces(tree, event, maskedSql);
                    }
                }
            }
        }

        void expire() {
            long now = System.nanoTime();
            tick = now;
            untilTick = TICK_EVENTS;
            trees.values().removeIf(tree -> now - tree.created > TREE_NANOS);
            Iterator<Pipeline> iterator = endpoints.values().iterator();
            while (iterator.hasNext()) {
                Pipeline pipeline = iterator.next();
                if (now - pipeline.lastUsed > IDLE_NANOS) {
                    iterator.remove();
                    pipeline.close();
                }
            }
        }
    }

    // Unique per route, connection/statement scope allocator and root scope id.
    private static final class TreeKey {
        final long route;
        final boolean statement;
        final long root;

        TreeKey(long route, boolean statement, long root) {
            this.route = route;
            this.statement = statement;
            this.root = root;
        }

        @Override
        public boolean equals(Object other) {
            if (!(other instanceof TreeKey)) {
                return false;
            }
            TreeKey key = (TreeKey) other;
            return route == key.route && statement == key.statement && root == key.root;
        }

        @Override
        public int hashCode() {
            int hash = Long.hashCode(route) * 31 + Long.hashCode(root);
            return statement ? hash * 31 + 1 : hash * 31;
        }
    }

    private static final class Tree {
        static final Object ENDED = new Object();
        final SpanContext parent;
        final long created = System.nanoTime();
        final List<PerformanceLogEvent> events = new ArrayList<>(8);
        // Scope id -> START event while open, ENDED marker once closed. Never iterated.
        final Map<Long, Object> starts = new HashMap<>(16);
        boolean overflow;

        Tree(SpanContext parent) {
            this.parent = parent;
        }
    }

    private static final class Pipeline {
        final OtlpConfiguration configuration;
        final SdkTracerProvider traces;
        final TreeExporter exports;
        final SdkMeterProvider metrics;
        final Tracer tracer;
        final PerformanceActivityMetrics performanceMetrics;
        final SafeMetrics metricDelivery;
        long lastUsed = System.nanoTime();
        boolean closed;

        Pipeline(Key key) {
            Properties options = new Properties();
            options.setProperty("otelEndpoint", key.endpoint);
            if (key.callback != null) {
                options.setProperty("otelAccessTokenCallback", key.callback);
            }
            configuration = OtlpConfiguration.forUserEndpoint(options, key.loader, System::currentTimeMillis);
            SdkTracerProvider traceProvider = null;
            SdkMeterProvider meterProvider = null;
            SpanExporter spanExporter = null;
            MetricExporter metricExporter = null;
            try {
                Resource resource = Resource
                        .create(Attributes.of(AttributeKey.stringKey("service.name"), "mssql-jdbc"));
                spanExporter = new SafeSpans(OtlpHttpSpanExporter.builder().setEndpoint(configuration.endpoint)
                        .setHeaders(configuration).setConnectTimeout(EXPORT_TIMEOUT).setTimeout(EXPORT_TIMEOUT)
                        .setRetryPolicy(null).setMeterProvider(MeterProvider.noop()).build());
                // Admission must be atomic for a whole tree. A BatchSpanProcessor drops individual spans at capacity.
                traceProvider = SdkTracerProvider.builder().setResource(resource)
                        .setSampler(Sampler.parentBased(Sampler.alwaysOn())).build();
                metricExporter = new SafeMetrics(OtlpHttpMetricExporter.builder()
                        .setEndpoint(configuration.metricsEndpoint).setHeaders(configuration)
                        .setConnectTimeout(EXPORT_TIMEOUT).setTimeout(EXPORT_TIMEOUT).setRetryPolicy(null).build());
                metricDelivery = (SafeMetrics) metricExporter;
                meterProvider = SdkMeterProvider.builder().setResource(resource)
                        .registerMetricReader(PeriodicMetricReader.builder(metricExporter)
                                .setInterval(Duration.ofSeconds(key.metricExportIntervalSeconds)).build())
                        .build();
                traces = traceProvider;
                exports = new TreeExporter(spanExporter);
                metrics = meterProvider;
                OpenTelemetrySdk sdk = OpenTelemetrySdk.builder().setTracerProvider(traces).setMeterProvider(metrics)
                        .build();
                String packagedVersion = SQLServerDriver.class.getPackage().getImplementationVersion();
                SQLServerDriver driver = new SQLServerDriver();
                final String version = packagedVersion == null || packagedVersion.isEmpty() ? driver.getMajorVersion()
                        + "." + driver.getMinorVersion() : packagedVersion;
                tracer = sdk.getTracer(SCOPE, version);
                // Shared metrics use the one-argument API. Supply the actual driver scope version without
                // changing its bounded schema or creating another aggregation/instrumentation implementation.
                OpenTelemetry versioned = new OpenTelemetry() {
                    @Override
                    public TracerProvider getTracerProvider() {
                        return sdk.getTracerProvider();
                    }

                    @Override
                    public MeterProvider getMeterProvider() {
                        return sdk.getMeterProvider();
                    }

                    @Override
                    public Meter getMeter(String scope) {
                        return sdk.meterBuilder(scope).setInstrumentationVersion(version).build();
                    }

                    @Override
                    public ContextPropagators getPropagators() {
                        return sdk.getPropagators();
                    }
                };
                performanceMetrics = new PerformanceActivityMetrics(versioned, SCOPE);
            } catch (Throwable e) {
                TelemetryFailureLogger.rethrowFatal(e);
                TelemetryFailureLogger.severe("SDK and exporter initialization", e);
                cleanup("configuration cleanup", configuration::close);
                if (traceProvider != null) {
                    cleanup("trace SDK cleanup", traceProvider::shutdown);
                }
                if (spanExporter != null) {
                    cleanup("span exporter cleanup", spanExporter::shutdown);
                }
                if (meterProvider != null) {
                    cleanup("metric SDK cleanup", meterProvider::shutdown);
                } else if (metricExporter != null) {
                    cleanup("metric exporter cleanup", metricExporter::shutdown);
                }
                throw new IllegalStateException("Telemetry transport unavailable");
            }
        }

        void metrics(PerformanceLogEvent event) {
            performanceMetrics.record(event, null);
        }

        void traces(Tree tree, PerformanceLogEvent root, String maskedSql) {
            // Both root kinds honor the captured parent's sampling decision. Never replay a partial tree or
            // cast the sampler's non-recording spans to ReadableSpan; invalid parents remain ordinary new roots.
            if (tree.parent.isValid() && !tree.parent.isSampled()) {
                return;
            }
            // Validate closure before creating any SDK spans, not after a partial replay has already escaped.
            Set<Long> available = new HashSet<>();
            available.add(root.getScopeId());
            for (int i = tree.events.size() - 2; i >= 0; i--) {
                PerformanceLogEvent event = tree.events.get(i);
                if (!available.contains(event.getParentScopeId()) || !available.add(event.getScopeId())) {
                    return;
                }
            }
            Map<Long, Span> spans = new LinkedHashMap<>();
            // END order is children first. Build in reverse so parent context exists before its descendants.
            List<PerformanceLogEvent> ordered = new ArrayList<>(tree.events);
            Collections.reverse(ordered);
            boolean statement = root.getStatementId() != 0;
            for (PerformanceLogEvent event : ordered) {
                boolean isRoot = event.getParentScopeId() == 0;
                Span parentSpan = spans.get(event.getParentScopeId());
                Context parent = Context.root().with(isRoot ? Span.wrap(tree.parent) : parentSpan);
                String spanName = UserOtelSpanAttributeFilters.spanName(event);
                String phase = spanName.substring(spanName.lastIndexOf('.') + 1);
                Map<String, Object> metadata = event.getAttributes();
                boolean addSql = statement && isRoot && maskedSql != null;
                if (addSql || metadata.containsKey("db.query.text")) {
                    metadata = new LinkedHashMap<>(metadata);
                    metadata.remove("db.query.text");
                    if (addSql) {
                        metadata.put("db.query.text", maskedSql);
                    }
                }
                Attributes attributes;
                if (statement) {
                    attributes = StatementAttributePolicy.span(metadata, isRoot,
                            event.getActivity() == PerformanceActivity.STATEMENT_ATTEMPT, phase);
                } else {
                    attributes = ConnectionAttributePolicy.span(metadata, isRoot,
                            event.getActivity() == PerformanceActivity.CONNECTION_ATTEMPT, phase, null);
                }
                SpanBuilder builder = tracer.spanBuilder(spanName).setParent(parent)
                        .setSpanKind(isRoot ? SpanKind.CLIENT : SpanKind.INTERNAL)
                        .setStartTimestamp(event.getStartEpochNanos(), TimeUnit.NANOSECONDS)
                        .setAllAttributes(attributes).setAttribute("mssql.activity", event.getActivity().name());
                Span span = builder.startSpan();
                if (isRoot) {
                    diagnostics(span, event, statement);
                }
                if (event.hasException()) {
                    span.setStatus(StatusCode.ERROR);
                    span.setAttribute("mssql.error.category",
                            statement ? StatementAttributePolicy.category(metadata.get("mssql.error.category"))
                                      : ConnectionAttributePolicy.category(metadata.get("mssql.error.category")));
                    span.setAttribute("error.type",
                            statement ? StatementAttributePolicy.errorType(metadata.get("error.type"))
                                      : ConnectionAttributePolicy.errorType(metadata.get("error.type")));
                    if (!event.getErrorAttributes().isEmpty()) {
                        // Only the origin carries detailed error evidence; enclosing failures retain summaries.
                        span.addEvent("mssql.driver.error",
                                statement ? StatementAttributePolicy.error(event.getErrorAttributes())
                                          : ConnectionAttributePolicy.error(event.getErrorAttributes()),
                                event.getEndEpochNanos(), TimeUnit.NANOSECONDS);
                    }
                }
                spans.put(event.getScopeId(), span);
            }
            List<SpanData> completed = new ArrayList<>(tree.events.size());
            for (PerformanceLogEvent event : tree.events) {
                Span span = spans.get(event.getScopeId());
                if (span != null) {
                    span.end(event.getEndEpochNanos(), TimeUnit.NANOSECONDS);
                    completed.add(((ReadableSpan) span).toSpanData());
                }
            }
            exports.offer(completed);
        }

        @SuppressWarnings("unchecked")
        private static void diagnostics(Span span, PerformanceLogEvent root, boolean statement) {
            // Core freezes and bounds these root-only lists. Keep synthetic inputs bounded as well, and reuse
            // the same independent event name/value allowlists as the application-owned callback route.
            List<Map<String, Object>> diagnostics = root.getDiagnosticEvents();
            for (int i = Math.max(0, diagnostics.size() - 128); i < diagnostics.size(); i++) {
                Map<String, Object> diagnostic = diagnostics.get(i);
                if (diagnostic == null) {
                    continue;
                }
                Object name = diagnostic.get("name");
                Object timestamp = diagnostic.get("timestamp");
                Object attributes = diagnostic.get("attributes");
                if (name instanceof String && timestamp instanceof Long && attributes instanceof Map
                        && (Long) timestamp >= root.getStartEpochNanos()
                        && (Long) timestamp <= root.getEndEpochNanos()) {
                    Map<String, Object> values = (Map<String, Object>) attributes;
                    Attributes safe;
                    if (statement) {
                        safe = StatementAttributePolicy.diagnostic((String) name, values);
                    } else {
                        safe = ConnectionAttributePolicy.diagnostic((String) name, values);
                    }
                    if (safe != null) {
                        span.addEvent((String) name, safe, (Long) timestamp, TimeUnit.NANOSECONDS);
                    }
                }
            }
        }

        boolean flush(long deadline) {
            boolean result = exports.flush(deadline);
            boolean metricsFlushed = await(metrics.forceFlush(), deadline);
            // PeriodicMetricReader.forceFlush() calls export(), not MetricExporter.flush().
            // Its successful completion alone does not mean that export succeeded.
            boolean metricsDelivered = metricDelivery.failures.getAndSet(0) == 0;
            return metricsFlushed && metricsDelivered && result;
        }

        void close() {
            closed = true;
            cleanup("configuration cleanup", configuration::close);
            cleanup("export worker cleanup", exports::close);
            cleanup("trace SDK cleanup", traces::shutdown);
            cleanup("metric SDK cleanup", metrics::shutdown);
        }
    }

    private static void cleanup(String stage, Runnable action) {
        try {
            action.run();
        } catch (Throwable failure) {
            TelemetryFailureLogger.rethrowFatal(failure);
            TelemetryFailureLogger.warning(stage, failure);
        }
    }

    private static final class TreeExporter {
        final SpanExporter delegate;
        final Semaphore spans = new Semaphore(2048);
        final ThreadPoolExecutor worker = new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(64), task -> {
                    Thread thread = new Thread(task, "mssql-user-otel-export");
                    thread.setDaemon(true);
                    thread.setContextClassLoader(UserEndpointTelemetryProvider.class.getClassLoader());
                    return thread;
                });

        TreeExporter(SpanExporter delegate) {
            this.delegate = delegate;
        }

        void offer(List<SpanData> tree) {
            if (!spans.tryAcquire(tree.size())) {
                return; // Drop the entire tree, never its root or a suffix of children.
            }
            try {
                worker.execute(() -> {
                    try {
                        CompletableResultCode result = delegate.export(tree);
                        result.join(EXPORT_TIMEOUT.toNanos(), TimeUnit.NANOSECONDS);
                        if (!result.isDone() || !result.isSuccess()) {
                            TelemetryFailureLogger.warning("OTLP span delivery failed or timed out", null);
                        }
                    } catch (Throwable e) {
                        TelemetryFailureLogger.rethrowFatal(e);
                        TelemetryFailureLogger.warning("OTLP span export", e);
                    } finally {
                        spans.release(tree.size());
                    }
                });
            } catch (RejectedExecutionException e) {
                TelemetryFailureLogger.warning("OTLP span export scheduling", e);
                spans.release(tree.size());
            }
        }

        boolean flush(long deadline) {
            CompletableResultCode completion = new CompletableResultCode();
            try {
                worker.execute(() -> {
                    try {
                        if (await(delegate.flush(), deadline)) {
                            completion.succeed();
                        } else {
                            completion.fail();
                        }
                    } catch (Throwable e) {
                        TelemetryFailureLogger.rethrowFatal(e);
                        TelemetryFailureLogger.warning("OTLP flush", e);
                        completion.fail();
                    }
                });
            } catch (RejectedExecutionException e) {
                TelemetryFailureLogger.warning("OTLP flush scheduling", e);
                return false;
            }
            return await(completion, deadline);
        }

        void close() {
            worker.shutdownNow();
            delegate.shutdown();
        }
    }

    private static boolean await(CompletableResultCode result, long deadline) {
        long remaining = deadline - System.nanoTime();
        if (remaining > 0) {
            result.join(remaining, TimeUnit.NANOSECONDS);
        }
        return result.isDone() && result.isSuccess();
    }

    private static final class SafeSpans implements SpanExporter {
        final SpanExporter delegate;
        final AtomicInteger failures = new AtomicInteger();

        SafeSpans(SpanExporter delegate) {
            this.delegate = delegate;
        }

        @Override
        public CompletableResultCode export(Collection<SpanData> spans) {
            try {
                return observe(delegate.export(spans), "OTLP span delivery", failures);
            } catch (Throwable e) {
                TelemetryFailureLogger.rethrowFatal(e);
                failures.incrementAndGet();
                TelemetryFailureLogger.warning("OTLP span exporter", e);
                return CompletableResultCode.ofFailure();
            }
        }

        @Override
        public CompletableResultCode flush() {
            try {
                return observedFlush(delegate.flush(), "OTLP span flush", failures);
            } catch (Throwable failure) {
                TelemetryFailureLogger.rethrowFatal(failure);
                TelemetryFailureLogger.warning("OTLP span flush", failure);
                return CompletableResultCode.ofFailure();
            }
        }

        @Override
        public CompletableResultCode shutdown() {
            try {
                return observe(delegate.shutdown(), "OTLP span shutdown", failures);
            } catch (Throwable failure) {
                TelemetryFailureLogger.rethrowFatal(failure);
                TelemetryFailureLogger.warning("OTLP span shutdown", failure);
                return CompletableResultCode.ofFailure();
            }
        }
    }

    private static final class SafeMetrics implements MetricExporter {
        final MetricExporter delegate;
        final AtomicInteger failures = new AtomicInteger();

        SafeMetrics(MetricExporter delegate) {
            this.delegate = delegate;
        }

        @Override
        public CompletableResultCode export(Collection<MetricData> metrics) {
            try {
                return observe(delegate.export(metrics), "OTLP metric delivery", failures);
            } catch (Throwable e) {
                TelemetryFailureLogger.rethrowFatal(e);
                failures.incrementAndGet();
                TelemetryFailureLogger.warning("OTLP safe metric exporter", e);
                return CompletableResultCode.ofFailure();
            }
        }

        @Override
        public io.opentelemetry.sdk.metrics.data.AggregationTemporality getAggregationTemporality(
                io.opentelemetry.sdk.metrics.InstrumentType type) {
            return delegate.getAggregationTemporality(type);
        }

        @Override
        public io.opentelemetry.sdk.metrics.Aggregation getDefaultAggregation(
                io.opentelemetry.sdk.metrics.InstrumentType type) {
            return delegate.getDefaultAggregation(type);
        }

        @Override
        public CompletableResultCode flush() {
            try {
                return observedFlush(delegate.flush(), "OTLP metric flush", failures);
            } catch (Throwable failure) {
                TelemetryFailureLogger.rethrowFatal(failure);
                TelemetryFailureLogger.warning("OTLP metric flush", failure);
                return CompletableResultCode.ofFailure();
            }
        }

        @Override
        public CompletableResultCode shutdown() {
            try {
                return observe(delegate.shutdown(), "OTLP metric shutdown", failures);
            } catch (Throwable failure) {
                TelemetryFailureLogger.rethrowFatal(failure);
                TelemetryFailureLogger.warning("OTLP metric shutdown", failure);
                return CompletableResultCode.ofFailure();
            }
        }
    }

    private static CompletableResultCode observe(CompletableResultCode result, String stage, AtomicInteger failures) {
        result.whenComplete(() -> {
            if (!result.isSuccess()) {
                failures.incrementAndGet();
                TelemetryFailureLogger.warning(stage, null);
            }
        });
        return result;
    }

    private static CompletableResultCode observedFlush(CompletableResultCode result, String stage,
            AtomicInteger failures) {
        CompletableResultCode completion = new CompletableResultCode();
        result.whenComplete(() -> {
            if (result.isSuccess() && failures.getAndSet(0) == 0) {
                completion.succeed();
            } else {
                TelemetryFailureLogger.warning(stage, null);
                completion.fail();
            }
        });
        return completion;
    }

    private static Registry registry(int queueCapacity) {
        if (queueCapacity == DEFAULT_QUEUE_CAPACITY) {
            Registry current = registry;
            if (current == null || current.closed) {
                synchronized (UserEndpointTelemetryProvider.class) {
                    current = registry;
                    if (current == null || current.closed) {
                        current = new Registry(queueCapacity);
                        registry = current;
                    }
                }
            }
            registries.put(queueCapacity, current);
            return current;
        }
        return registries.computeIfAbsent(queueCapacity, Registry::new);
    }
}
