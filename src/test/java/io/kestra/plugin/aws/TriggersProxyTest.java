package io.kestra.plugin.aws;

import java.net.Proxy;

import org.junit.jupiter.api.Test;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.runners.RunContextFactory;

import jakarta.inject.Inject;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * msk and healthlake triggers build their clients from awsClientConfig(): the rendered config must carry the proxy.
 */
@KestraTest
class TriggersProxyTest {
    @Inject
    private RunContextFactory runContextFactory;

    private static ProxyConfiguration proxy() {
        return ProxyConfiguration.builder()
            .type(Property.ofValue(Proxy.Type.HTTP))
            .address(Property.ofValue("proxy.example.com"))
            .port(Property.ofValue(3128))
            .username(Property.ofValue("user"))
            .password(Property.ofValue("secret"))
            .build();
    }

    @Test
    void mskTriggerRendersProxy() throws Exception {
        var trigger = io.kestra.plugin.aws.msk.Trigger.builder().id(IdUtils.create()).type("t").proxy(proxy()).build();
        var rendered = trigger.awsClientConfig(runContextFactory.of()).proxy();
        assertEquals("proxy.example.com", rendered.host());
        assertEquals(3128, rendered.port());
        assertEquals("user", rendered.username());
    }

    @Test
    void healthlakeTriggerRendersProxy() throws Exception {
        var trigger = io.kestra.plugin.aws.healthlake.Trigger.builder().id(IdUtils.create()).type("t").proxy(proxy()).build();
        var rendered = trigger.awsClientConfig(runContextFactory.of()).proxy();
        assertEquals("proxy.example.com", rendered.host());
        assertEquals(3128, rendered.port());
    }
}
