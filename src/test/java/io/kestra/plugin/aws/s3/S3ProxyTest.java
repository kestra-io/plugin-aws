package io.kestra.plugin.aws.s3;

import java.net.Proxy;
import java.util.List;

import org.junit.jupiter.api.Test;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.plugin.aws.LoopbackProxy;
import io.kestra.plugin.aws.s3.models.S3Object;

import jakarta.inject.Inject;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tasks that build inner tasks by copying the connection fields one by one must forward the proxy.
 */
@KestraTest
class S3ProxyTest {
    private static final String EMPTY_LIST = "<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2011-06-15/\"><Name>b</Name><KeyCount>0</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated></ListBucketResult>";
    private static final String COPY_RESULT = "<CopyObjectResult><ETag>\"etag\"</ETag><LastModified>2026-01-01T00:00:00.000Z</LastModified></CopyObjectResult>";

    @Inject
    private RunContextFactory runContextFactory;

    private static ProxyConfiguration proxyConfig(LoopbackProxy proxy) {
        return ProxyConfiguration.builder()
            .type(Property.ofValue(Proxy.Type.HTTP))
            .address(Property.ofValue("127.0.0.1"))
            .port(Property.ofValue(proxy.port()))
            .username(Property.ofValue("user"))
            .password(Property.ofValue("secret"))
            .build();
    }

    private static final String ENDPOINT = "http://s3.proxy-test.invalid";

    @Test
    void downloadsListsThroughProxy() throws Exception {
        try (var proxy = new LoopbackProxy("user", "secret", request -> EMPTY_LIST)) {
            Downloads.builder()
                .id(IdUtils.create())
                .type(Downloads.class.getName())
                .endpointOverride(Property.ofValue(ENDPOINT))
                .proxy(proxyConfig(proxy))
                .region(Property.ofValue("us-east-1"))
                .accessKeyId(Property.ofValue("ak"))
                .secretKeyId(Property.ofValue("sk"))
                .forcePathStyle(Property.ofValue(true))
                .compatibilityMode(Property.ofValue(true))
                .bucket(Property.ofValue("b"))
                .action(Property.ofValue(ActionInterface.Action.NONE))
                .build()
                .run(runContextFactory.of());

            assertTrue(proxy.authorized() >= 1);
        }
    }

    @Test
    void downloadListsMultipleFilesThroughProxy() throws Exception {
        try (var proxy = new LoopbackProxy("user", "secret", request -> EMPTY_LIST)) {
            Download.builder()
                .id(IdUtils.create())
                .type(Download.class.getName())
                .endpointOverride(Property.ofValue(ENDPOINT))
                .proxy(proxyConfig(proxy))
                .region(Property.ofValue("us-east-1"))
                .accessKeyId(Property.ofValue("ak"))
                .secretKeyId(Property.ofValue("sk"))
                .forcePathStyle(Property.ofValue(true))
                .compatibilityMode(Property.ofValue(true))
                .bucket(Property.ofValue("b"))
                .prefix(Property.ofValue("folder/"))
                .build()
                .run(runContextFactory.of());

            assertTrue(proxy.authorized() >= 1);
        }
    }

    @Test
    void deleteActionGoesThroughProxy() throws Exception {
        try (var proxy = new LoopbackProxy("user", "secret", request -> "")) {
            var task = Downloads.builder()
                .id(IdUtils.create())
                .type(Downloads.class.getName())
                .endpointOverride(Property.ofValue(ENDPOINT))
                .proxy(proxyConfig(proxy))
                .region(Property.ofValue("us-east-1"))
                .accessKeyId(Property.ofValue("ak"))
                .secretKeyId(Property.ofValue("sk"))
                .forcePathStyle(Property.ofValue(true))
                .compatibilityMode(Property.ofValue(true))
                .bucket(Property.ofValue("b"))
                .action(Property.ofValue(ActionInterface.Action.DELETE))
                .build();

            S3Service.performAction(
                List.of(S3Object.builder().key("in/a.txt").build()), task.getAction(), null, runContextFactory.of(), task, task
            );

            assertEquals(1, proxy.seen().stream().filter(s -> "DELETE".equals(s.method()) && s.status() == 200).count());
        }
    }

    @Test
    void moveActionGoesThroughProxy() throws Exception {
        try (var proxy = new LoopbackProxy("user", "secret", request -> "PUT".equals(request.method()) ? COPY_RESULT : "")) {
            var task = Downloads.builder()
                .id(IdUtils.create())
                .type(Downloads.class.getName())
                .endpointOverride(Property.ofValue(ENDPOINT))
                .proxy(proxyConfig(proxy))
                .region(Property.ofValue("us-east-1"))
                .accessKeyId(Property.ofValue("ak"))
                .secretKeyId(Property.ofValue("sk"))
                .forcePathStyle(Property.ofValue(true))
                .compatibilityMode(Property.ofValue(true))
                .bucket(Property.ofValue("b"))
                .action(Property.ofValue(ActionInterface.Action.MOVE))
                .moveTo(Copy.CopyObject.builder().bucket(Property.ofValue("archive")).key(Property.ofValue("archived")).build())
                .build();

            S3Service.performAction(
                List.of(S3Object.builder().key("in/a.txt").build()), task.getAction(), task.getMoveTo(), runContextFactory.of(), task, task
            );

            assertTrue(proxy.seen().stream().anyMatch(s -> ("PUT".equals(s.method()) || "CONNECT".equals(s.method())) && s.status() == 200), "copy through proxy");
            assertTrue(proxy.seen().stream().anyMatch(s -> "DELETE".equals(s.method()) && s.status() == 200), "delete through proxy");
        }
    }

    @Test
    void copyWithDeleteGoesThroughProxy() throws Exception {
        try (var proxy = new LoopbackProxy("user", "secret", request -> "PUT".equals(request.method()) ? COPY_RESULT : "")) {
            Copy.builder()
                .id(IdUtils.create())
                .type(Copy.class.getName())
                .endpointOverride(Property.ofValue(ENDPOINT))
                .proxy(proxyConfig(proxy))
                .region(Property.ofValue("us-east-1"))
                .accessKeyId(Property.ofValue("ak"))
                .secretKeyId(Property.ofValue("sk"))
                .forcePathStyle(Property.ofValue(true))
                .compatibilityMode(Property.ofValue(true))
                .from(Copy.CopyObjectFrom.builder().bucket(Property.ofValue("source")).key(Property.ofValue("in/a.txt")).build())
                .to(Copy.CopyObject.builder().bucket(Property.ofValue("archive")).key(Property.ofValue("archived/a.txt")).build())
                .delete(Property.ofValue(true))
                .build()
                .run(runContextFactory.of());

            assertTrue(proxy.seen().stream().anyMatch(s -> "DELETE".equals(s.method()) && s.status() == 200), "delete through proxy");
        }
    }
}
