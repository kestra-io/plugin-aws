package io.kestra.plugin.aws.lambda;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.file.Files;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.http.HttpHeaders;
import org.apache.http.entity.ContentType;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.annotations.VisibleForTesting;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Metric;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.models.executions.metrics.Timer;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;
import io.kestra.core.serializers.JacksonMapper;
import io.kestra.plugin.aws.lambda.Invoke.Output;
import io.kestra.plugin.aws.s3.ObjectOutput;
import io.kestra.plugin.aws.shared.AbstractConnection;
import io.kestra.plugin.aws.shared.ConnectionUtils;
import io.kestra.plugin.aws.utils.KillableClients;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import lombok.AccessLevel;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;
import lombok.extern.slf4j.Slf4j;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.cloudwatchlogs.CloudWatchLogsClient;
import software.amazon.awssdk.services.cloudwatchlogs.model.FilterLogEventsRequest;
import software.amazon.awssdk.services.cloudwatchlogs.model.FilteredLogEvent;
import software.amazon.awssdk.services.lambda.LambdaClient;
import software.amazon.awssdk.services.lambda.model.InvokeRequest;
import software.amazon.awssdk.services.lambda.model.InvokeResponse;
import software.amazon.awssdk.services.lambda.model.LambdaException;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Invoke an AWS Lambda function",
    description = """
        Synchronously invokes a Lambda by ARN or name with an optional JSON payload.
        Stores the response body to internal storage and captures content type and size.
        Fails if the function returns functionError.
        The post-invoke CloudWatch Logs fetch uses the same connection settings as the invoke, including `endpointOverride` and `proxy`.
        With a Lambda-only endpoint (e.g. a Lambda VPC interface endpoint), the log fetch fails and is only logged as a WARN."""
)
@Plugin(
    examples = {
        @Example(
            title = "Invoke given Lambda function and wait for its completion",
            full = true,
            code = """
                id: aws_lambda_invoke
                namespace: company.team

                tasks:
                  - id: invoke
                    type: io.kestra.plugin.aws.lambda.Invoke
                    accessKeyId: "{{ secret('AWS_ACCESS_KEY_ID') }}"
                    secretKeyId: "{{ secret('AWS_SECRET_KEY_ID') }}"
                    region: "eu-central-1"
                    functionArn: "arn:aws:lambda:eu-central-1:123456789012:function:my-function"
                """
        ),
        @Example(
            title = "Invoke given Lambda function with given payload parameters and wait for its completion. Payload is a map of items",
            full = true,
            code = """
                id: aws_lambda_invoke
                namespace: company.team

                tasks:
                  - id: invoke
                    type: io.kestra.plugin.aws.lambda.Invoke
                    accessKeyId: "{{ secret('AWS_ACCESS_KEY_ID') }}"
                    secretKeyId: "{{ secret('AWS_SECRET_KEY_ID') }}"
                    region: "eu-central-1"
                    functionArn: "arn:aws:lambda:eu-central-1:123456789012:function:my-function"
                    functionPayload:
                        id: 1
                        firstname: "John"
                        lastname: "Doe"
                """
        ),
        @Example(
            title = "Invoke a long-running Lambda function once per task attempt, leaving retries to the task",
            full = true,
            code = """
                id: aws_lambda_invoke_long_running
                namespace: company.team

                tasks:
                  - id: invoke
                    type: io.kestra.plugin.aws.lambda.Invoke
                    accessKeyId: "{{ secret('AWS_ACCESS_KEY_ID') }}"
                    secretKeyId: "{{ secret('AWS_SECRET_KEY_ID') }}"
                    region: "eu-central-1"
                    functionArn: "arn:aws:lambda:eu-central-1:123456789012:function:my-slow-function"
                    socketTimeout: PT10M
                    sdkMaxAttempts: 1
                    retry:
                      type: constant
                      interval: PT30S
                      maxAttempts: 2
                """
        )
    },
    metrics = {
        @Metric(name = "file.size", type = Counter.TYPE),
        @Metric(name = "duration", type = Timer.TYPE)
    }
)

@Slf4j
public class Invoke extends AbstractConnection implements RunnableTask<Output> {

    private static final ObjectMapper OBJECT_MAPPER = JacksonMapper.ofJson();

    // Above Lambda's 15-minute maximum, so the function's own timeout is the one reported.
    private static final Duration DEFAULT_SOCKET_TIMEOUT = Duration.ofSeconds(910);

    @Schema(
        title = "Function ARN or name",
        description = "Lambda ARN or name to invoke."
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> functionArn;

    @Schema(
        title = "Function payload",
        description = "Optional map rendered to JSON and sent as the request payload."
    )
    @PluginProperty(group = "advanced")
    private Property<Map<String, Object>> functionPayload;

    @Schema(
        title = "Socket read timeout",
        description = """
            How long to wait for the function's response; must be greater than zero.
            Defaults to `PT15M10S`, just above Lambda's 15-minute maximum, so the function's own timeout is the one reported.
            Lower it to fail sooner than the function's timeout; the task's `timeout` still bounds the whole run.
            """
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    private Property<Duration> socketTimeout = Property.ofValue(DEFAULT_SOCKET_TIMEOUT);

    @Schema(
        title = "AWS SDK attempts",
        description = """
            Total attempts the AWS SDK makes for one invocation, the first included, between 1 and 10.
            Defaults to the AWS SDK's retry strategy.
            Each SDK retry after a read timeout invokes the function again; set `1` to leave retries to the task's `retry`.
            """
    )
    @PluginProperty(group = "advanced")
    private Property<@Min(1) @Max(10) Integer> sdkMaxAttempts;

    @Builder.Default
    @Getter(AccessLevel.NONE)
    @EqualsAndHashCode.Exclude
    @ToString.Exclude
    private final AtomicBoolean isKilled = new AtomicBoolean(false);

    @Builder.Default
    @Getter(AccessLevel.NONE)
    @EqualsAndHashCode.Exclude
    @ToString.Exclude
    private final AtomicReference<LambdaClient> activeClient = new AtomicReference<>();

    @Override
    public Output run(RunContext runContext) throws Exception {
        final long start = System.nanoTime();
        final Instant invocationStart = Instant.now().minusSeconds(5);
        var functionArn = runContext.render(this.functionArn).as(String.class).orElseThrow();
        var requestPayload = runContext.render(this.functionPayload).asMap(String.class, Object.class).isEmpty() ? null
            : runContext.render(this.functionPayload).asMap(String.class, Object.class);
        var logger = runContext.logger();

        try (var lambda = client(runContext)) {
            activeClient.set(lambda);
            if (isKilled.get()) {
                throw new IllegalStateException("Lambda Invoke task was killed before invoking function: " + functionArn);
            }
            var builder = InvokeRequest.builder().functionName(functionArn);
            if (requestPayload != null && requestPayload.size() > 0) {
                var payload = SdkBytes.fromUtf8String(OBJECT_MAPPER.writeValueAsString(requestPayload));
                builder.payload(payload);
            }
            InvokeRequest request = builder.build();
            InvokeResponse res = lambda.invoke(request);
            Optional<String> contentTypeHeader = res.sdkHttpResponse().firstMatchingHeader(HttpHeaders.CONTENT_TYPE);
            ContentType contentType = parseContentType(contentTypeHeader);
            if (res.functionError() != null) {
                // If error response, then detect the message, and construct an exception, log
                // details and throw - this will throw an exception in any case
                handleError(functionArn, contentType, res.payload());
            }
            if (logger.isDebugEnabled()) {
                logger.debug("Lambda {} invoked successfully", functionArn);
            }
            Output out = handleContent(runContext, functionArn, contentType, res.payload());
            fetchAndLogLambdaLogs(runContext, functionArn, invocationStart);
            runContext.metric(Timer.of("duration", Duration.ofNanos(System.nanoTime() - start)));
            return out;
        } catch (LambdaException e) {
            throw new LambdaInvokeException("Lambda Invoke task execution failed for function: " + functionArn, e);
        } finally {
            activeClient.set(null);
        }
    }

    @Override
    public void kill() {
        if (isKilled.compareAndSet(false, true)) {
            // Thread.interrupt() does not unblock a socket read: closing the client frees the worker thread.
            var client = activeClient.getAndSet(null);
            if (client != null) {
                KillableClients.closeInBackground(client);
            }
        }
    }

    @VisibleForTesting
    CloudWatchLogsClient getCloudWatchLogsClient(RunContext runContext) throws IllegalVariableEvaluationException {
        return ConnectionUtils.configureSyncClient(awsClientConfig(runContext), CloudWatchLogsClient.builder()).build();
    }

    @VisibleForTesting
    LambdaClient client(final RunContext runContext) throws IllegalVariableEvaluationException {
        var clientConfig = awsClientConfig(runContext);
        var rSocketTimeout = runContext.render(this.socketTimeout).as(Duration.class).orElse(DEFAULT_SOCKET_TIMEOUT);
        if (rSocketTimeout.isZero() || rSocketTimeout.isNegative()) {
            throw new IllegalArgumentException("socketTimeout must be greater than 0, got " + rSocketTimeout);
        }
        var rSdkMaxAttempts = runContext.render(this.sdkMaxAttempts).as(Integer.class);
        if (rSdkMaxAttempts.isPresent() && (rSdkMaxAttempts.get() < 1 || rSdkMaxAttempts.get() > 10)) {
            throw new IllegalArgumentException("sdkMaxAttempts must be between 1 and 10, got " + rSdkMaxAttempts.get());
        }

        var builder = ConnectionUtils.configureSyncClient(clientConfig, LambdaClient.builder());
        // each SDK retry is a new invocation of the function, invisible to the task's own `retry`
        rSdkMaxAttempts.ifPresent(
            attempts -> builder.overrideConfiguration(
                config -> config.retryStrategy(strategy -> strategy.maxAttempts(attempts))
            )
        );
        // same pool settings as ConnectionUtils, plus read timeout and keepalive for a connection silent up to 15 min
        return builder
            .httpClientBuilder(
                serviceDefaults -> ConnectionUtils.apacheHttpClientBuilder(clientConfig)
                    .socketTimeout(rSocketTimeout)
                    .tcpKeepAlive(true)
                    .build()
            )
            .build();
    }

    @VisibleForTesting
    ContentType parseContentType(Optional<String> contentType) {
        if (contentType.isPresent()) {
            try {
                // Parse and construct content type reflecting the given header value
                var parsed = ContentType.parse(contentType.get());
                var known = ContentType.getByMimeType(parsed.getMimeType());
                if (known != null) {
                    // Apply charset only if it was provided originally
                    return ContentType.create(known.getMimeType(), parsed.getCharset());
                }
            } catch (Exception cte) {
                log.warn("Unable to parse Lambda response content type {}: {}", contentType.get(), cte.getMessage());
            }
        }
        // By default it's binary type
        return ContentType.APPLICATION_OCTET_STREAM;
    }

    @VisibleForTesting
    Optional<String> readError(String payload) {
        try {
            // Sample error from AWS could be:
            // {"errorMessage": "'path'", "errorType": "KeyError", "requestId":
            // "f32ff4cf-b0dc-44ec-a59a-4c5b18b836c3", "stackTrace": [" File \"/var/task/hello.py\",
            // line 12, in handler\n \"body\": \"Hello AWS Lambda!!! You have requested
            // {}\".format(event[\"path\"])\n"]}
            // TODO May be it's more resonable to return the whole payload as an error
            // but then there are risks:
            // 1) to expose something sensitive to unexpected readers
            // 2) to load too large string and cause memory/perf consumption w/o a reason
            final var message = OBJECT_MAPPER.readTree(payload).path("errorMessage");
            if (message.isValueNode()) {
                return Optional.of(message.asText());
            }
        } catch (JsonProcessingException e) {
            log.warn("Unable to read Lambda error response JSON: {}", e.getMessage());
        }
        return Optional.empty();
    }

    @VisibleForTesting
    void fetchAndLogLambdaLogs(RunContext runContext, String functionArn, Instant startTime) {
        var logger = runContext.logger();
        String functionName;

        try {
            functionName = extractFunctionName(functionArn);
        } catch (Exception e) {
            logger.warn("Unable to determine Lambda function name from ARN: {}", functionArn);
            return;
        }

        String logGroupName = "/aws/lambda/" + functionName;

        // Polling logic: 5 attempts, waiting 3 seconds between each
        int maxAttempts = 5;
        long sleepMillis = 3000;
        boolean logsFound = false;

        try (CloudWatchLogsClient logsClient = getCloudWatchLogsClient(runContext)) {
            for (int i = 0; i < maxAttempts; i++) {
                FilterLogEventsRequest request = FilterLogEventsRequest.builder()
                    .logGroupName(logGroupName)
                    .startTime(startTime.toEpochMilli())
                    .build();

                var response = logsClient.filterLogEvents(request);
                var events = response.events();

                if (events != null && !events.isEmpty()) {
                    events.stream()
                        .limit(1000)
                        .map(FilteredLogEvent::message)
                        .filter(message -> message != null && !message.isBlank())
                        .forEach(message -> logger.info("[lambda] {}", message.trim()));

                    logsFound = true;
                    break; // Exit early if found logs
                }

                // Wait before next retry, but not after the last attempt
                if (i < maxAttempts - 1) {
                    Thread.sleep(sleepMillis);
                }
            }

            if (!logsFound) {
                logger.debug("No CloudWatch logs found for {} after {} attempts.", functionName, maxAttempts);
            }

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            logger.warn("Log fetching interrupted for Lambda {}", functionArn);
        } catch (Exception e) {
            logger.warn("Failed to fetch CloudWatch logs for Lambda {}: {}", functionArn, e.getMessage());
        }
    }

    @VisibleForTesting
    private String extractFunctionName(String functionArnOrName) {
        if (functionArnOrName.contains(":function:")) {
            // Handle Full ARN
            return functionArnOrName.split(":function:")[1].split(":")[0];
        }
        // Handle just the name
        return functionArnOrName;
    }

    @VisibleForTesting
    void handleError(String functionArn, ContentType contentType, SdkBytes payload) {
        String errorPayload;
        try {
            errorPayload = payload.asUtf8String();
        } catch (UncheckedIOException e) {
            log.warn(
                "Lambda function response payload cannot be read as UTF8 string: {}",
                e.getMessage()
            );
            errorPayload = null;
        }
        if (log.isDebugEnabled()) {
            log.debug(
                "Lambda function error for {}: response type: {}, response payload: {}",
                functionArn, contentType, errorPayload
            );
        }
        if (
            errorPayload != null
                && ContentType.APPLICATION_JSON.getMimeType().equals(contentType.getMimeType())
        ) {
            throw new LambdaInvokeException(
                "Lambda Invoke task responded with error for function: " + functionArn
                    + ". Error: " + errorPayload
            );
        } else {
            throw new LambdaInvokeException(
                "Lambda Invoke task responded with error for function: " + functionArn
            );
        }
    }

    @VisibleForTesting
    Output handleContent(RunContext runContext, String functionArn, ContentType contentType,
        SdkBytes payload) {
        var logger = runContext.logger();
        try (var dataStream = payload.asInputStream()) {
            File tempFile = runContext.workingDir().createTempFile().toFile();
            // noinspection ResultOfMethodCallIgnored
            tempFile.delete();

            var size = Files.copy(dataStream, tempFile.toPath());
            // Doing the same as in S3Service.download()
            runContext.metric(Counter.of("file.size", size));
            var uri = runContext.storage().putFile(tempFile);
            if (logger.isDebugEnabled()) {
                logger.debug(
                    "Lambda invokation task completed {}: response type: {}, file: `{}",
                    functionArn, contentType, uri
                );
            }
            return Output.builder()
                .uri(uri)
                .contentLength(size)
                .contentType(contentType.toString()).build();
        } catch (IOException e) {
            throw new LambdaInvokeException(
                "Lambda Invoke task failed to read data for function: " + functionArn, e
            );
        }
    }

    @SuperBuilder
    @Getter
    public static class Output extends ObjectOutput implements io.kestra.core.models.tasks.Output {

        @Schema(
            title = "Response file URI",
            description = "Internal storage URI of the Lambda response body."
        )
        private final URI uri;

        @Schema(
            title = "Content length (bytes)"
        )

        private final Long contentLength;

        @Schema(
            title = "Content type",
            description = "MIME type parsed from the Lambda response headers."
        )
        private final String contentType;
    }
}
