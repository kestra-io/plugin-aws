package io.kestra.plugin.aws.s3;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.stream.Collectors;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;

@KestraTest
class TriggerMaxFilesTest {
    private static final int PAGE_SIZE = 2;

    @Inject
    private RunContextFactory runContextFactory;

    private HttpServer server;
    // key to ETag, in the order S3 lists keys
    private final NavigableMap<String, String> objects = new ConcurrentSkipListMap<>();

    @BeforeEach
    void startServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", this::handle);
        server.start();
    }

    @AfterEach
    void stopServer() {
        server.stop(0);
    }

    @Test
    void appliesMaxFilesAfterStateFiltering() throws Exception {
        List.of("in/a", "in/b", "in/c", "in/d", "in/e").forEach(key -> objects.put(key, "v1"));

        var trigger = trigger(ActionInterface.Action.NONE);
        var context = TestsUtils.mockTrigger(runContextFactory, trigger);

        assertThat(fired(trigger.evaluate(context.getKey(), context.getValue())), contains("CREATE in/a", "CREATE in/b"));
        assertThat(fired(trigger.evaluate(context.getKey(), context.getValue())), contains("CREATE in/c", "CREATE in/d"));
        assertThat(fired(trigger.evaluate(context.getKey(), context.getValue())), contains("CREATE in/e"));
        assertThat(fired(trigger.evaluate(context.getKey(), context.getValue())), empty());

        // an update over the limit must still be an update on the next poll
        List.of("in/b", "in/c", "in/d").forEach(key -> objects.put(key, "v2"));

        assertThat(fired(trigger.evaluate(context.getKey(), context.getValue())), contains("UPDATE in/b", "UPDATE in/c"));
        assertThat(fired(trigger.evaluate(context.getKey(), context.getValue())), contains("UPDATE in/d"));
    }

    @Test
    void deletesOnlyTheObjectsThatFire() throws Exception {
        List.of("in/a", "in/b", "in/c").forEach(key -> objects.put(key, "v1"));

        var trigger = trigger(ActionInterface.Action.DELETE);
        var context = TestsUtils.mockTrigger(runContextFactory, trigger);

        assertThat(fired(trigger.evaluate(context.getKey(), context.getValue())), contains("CREATE in/a", "CREATE in/b"));
        assertThat(objects.keySet(), contains("in/c"));
        assertThat(fired(trigger.evaluate(context.getKey(), context.getValue())), contains("CREATE in/c"));
        assertThat(objects.keySet(), empty());
    }

    private Trigger trigger(ActionInterface.Action action) {
        return Trigger.builder()
            .id("s3-max-files-" + IdUtils.create())
            .type(Trigger.class.getName())
            .endpointOverride(Property.ofValue("http://127.0.0.1:" + server.getAddress().getPort()))
            .region(Property.ofValue("us-east-1"))
            .accessKeyId(Property.ofValue("test"))
            .secretKeyId(Property.ofValue("test"))
            .forcePathStyle(Property.ofValue(true))
            .compatibilityMode(Property.ofValue(true))
            .bucket(Property.ofValue("bucket"))
            .prefix(Property.ofValue("in/"))
            .action(Property.ofValue(action))
            .maxFiles(Property.ofValue(2))
            .build();
    }

    @SuppressWarnings("unchecked")
    private static List<String> fired(java.util.Optional<io.kestra.core.models.executions.Execution> execution) {
        return execution
            .map(
                e -> ((List<Map<String, Object>>) e.getTrigger().getVariables().get("objects")).stream()
                    .map(object -> object.get("changeType") + " " + object.get("key"))
                    .toList()
            )
            .orElse(List.of());
    }

    // ListObjectsV2 in pages of PAGE_SIZE, GetObject and DeleteObject for a path style bucket
    private void handle(HttpExchange exchange) throws IOException {
        var path = exchange.getRequestURI().getPath();
        if (path.equals("/bucket") || path.equals("/bucket/")) {
            var token = java.util.Arrays.stream(exchange.getRequestURI().getQuery().split("&"))
                .filter(parameter -> parameter.startsWith("continuation-token="))
                .map(parameter -> parameter.substring("continuation-token=".length()))
                .findFirst();
            var rest = token.map(after -> objects.tailMap(after, false)).orElse(objects);
            var page = rest.entrySet().stream().limit(PAGE_SIZE).toList();
            var truncated = rest.size() > page.size();
            var contents = page.stream()
                .map(
                    object -> "<Contents><Key>%s</Key><ETag>\"%s\"</ETag><Size>2</Size><LastModified>2026-01-01T00:00:00.000Z</LastModified></Contents>"
                        .formatted(object.getKey(), object.getValue())
                )
                .collect(Collectors.joining());
            var next = truncated ? "<NextContinuationToken>" + page.getLast().getKey() + "</NextContinuationToken>" : "";
            respond(exchange, 200, "<ListBucketResult><IsTruncated>" + truncated + "</IsTruncated>" + next + contents + "</ListBucketResult>");
        } else if (exchange.getRequestMethod().equals("DELETE")) {
            objects.remove(path.substring("/bucket/".length()));
            respond(exchange, 204, "");
        } else {
            respond(exchange, 200, "ok");
        }
    }

    private static void respond(HttpExchange exchange, int status, String body) throws IOException {
        var bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(status, bytes.length == 0 ? -1 : bytes.length);
        try (var out = exchange.getResponseBody()) {
            out.write(bytes);
        }
    }
}
