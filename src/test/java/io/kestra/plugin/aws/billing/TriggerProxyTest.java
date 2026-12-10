package io.kestra.plugin.aws.billing;

import java.net.Proxy;

import org.junit.jupiter.api.Test;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.property.Property;
import io.kestra.core.utils.IdUtils;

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
    void copyConnectionForwardsProxy() {
        var trigger = AnomalyTrigger.builder().id(IdUtils.create()).type(AnomalyTrigger.class.getName()).proxy(PROXY).build();
        var builder = GetAnomalies.builder();

        trigger.copyConnection(builder);

        assertSame(PROXY, builder.build().getProxy());
    }
}
