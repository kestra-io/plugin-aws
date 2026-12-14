package io.kestra.plugin.aws.lambda;

import java.net.Proxy;
import java.util.concurrent.CopyOnWriteArrayList;

import org.junit.jupiter.api.Test;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.plugin.aws.LoopbackProxy;

import jakarta.inject.Inject;
import software.amazon.awssdk.services.lambda.model.InvokeRequest;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@KestraTest
class InvokeProxyTest {
    @Inject
    private RunContextFactory runContextFactory;

    private Invoke invoke(int proxyPort, String password) {
        return Invoke.builder()
            .id(IdUtils.create())
            .type(Invoke.class.getName())
            .functionArn(Property.ofValue("arn:aws:lambda:us-east-1:123456789012:function:my-function"))
            .region(Property.ofValue("us-east-1"))
            .accessKeyId(Property.ofValue("ak"))
            .secretKeyId(Property.ofValue("sk"))
            // not resolvable: the call can only succeed through the proxy
            .endpointOverride(Property.ofValue("http://lambda.proxy-test.invalid"))
            .proxy(
                ProxyConfiguration.builder()
                    .type(Property.ofValue(Proxy.Type.HTTP))
                    .address(Property.ofValue("127.0.0.1"))
                    .port(Property.ofValue(proxyPort))
                    .username(Property.ofValue("user"))
                    .password(Property.ofValue(password))
                    .build()
            )
            .build();
    }

    @Test
    void clientReachesLambdaThroughAuthenticatedProxy() throws Exception {
        try (var proxy = new LoopbackProxy("user", "secret", request -> "{}")) {
            var runContext = runContextFactory.of();
            try (var client = invoke(proxy.port(), "secret").client(runContext)) {
                var response = client.invoke(InvokeRequest.builder().functionName("my-function").build());
                assertEquals(200, response.statusCode());
            }
            assertTrue(proxy.authorized() >= 1);
        }
    }

    @Test
    void cloudWatchLogsFetchGoesThroughAuthenticatedProxy() throws Exception {
        var logRequests = new CopyOnWriteArrayList<String>();
        try (var proxy = new LoopbackProxy("user", "secret", request -> {
            if (request.body().contains("logGroupName")) {
                logRequests.add(request.body());
                return "{\"events\":[{\"message\":\"hello\"}]}";
            }
            return "{}";
        })) {
            var task = invoke(proxy.port(), "secret");

            task.run(runContextFactory.of());

            assertEquals(1, logRequests.size());
            assertTrue(proxy.authorized() >= 2);
        }
    }

    @Test
    void wrongProxyPasswordIsRejected() throws Exception {
        try (var proxy = new LoopbackProxy("user", "secret", request -> "{}")) {
            var runContext = runContextFactory.of();
            try (var client = invoke(proxy.port(), "wrong").client(runContext)) {
                assertThrows(Exception.class, () -> client.invoke(InvokeRequest.builder().functionName("my-function").build()));
            }
            assertTrue(proxy.count(407) >= 1);
            assertEquals(0, proxy.authorized());
        }
    }
}
