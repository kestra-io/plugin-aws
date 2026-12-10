package io.kestra.plugin.aws.kinesis;

import java.net.Proxy;

import org.junit.jupiter.api.Test;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.property.Property;

import static org.junit.jupiter.api.Assertions.assertSame;

class TriggerProxyTest {
    private static final ProxyConfiguration PROXY = proxy();

    private static ProxyConfiguration proxy() {
        return ProxyConfiguration.builder()
            .type(Property.ofValue(Proxy.Type.HTTP))
            .address(Property.ofValue("proxy.example.com"))
            .port(Property.ofValue(3128))
            .build();
    }

    @Test
    void pollingTriggerForwardsProxyToConsume() {
        var trigger = Trigger.builder().id("t").type(Trigger.class.getName()).proxy(PROXY).build();
        assertSame(PROXY, trigger.consumeTask().getProxy());
    }

    @Test
    void realtimeTriggerForwardsProxyToConsume() {
        var trigger = RealtimeTrigger.builder().id("t").type(RealtimeTrigger.class.getName()).proxy(PROXY).build();
        assertSame(PROXY, trigger.consumeTask().getProxy());
    }
}
