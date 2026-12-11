package io.kestra.plugin.aws.s3;

import java.net.Proxy;

import org.junit.jupiter.api.Test;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.property.Property;
import io.kestra.core.utils.IdUtils;
import io.kestra.plugin.aws.s3.models.S3Object;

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
    void innerListAndDownloadForwardProxy() {
        var trigger = Trigger.builder()
            .id(IdUtils.create())
            .type(Trigger.class.getName())
            .proxy(PROXY)
            .build();

        assertSame(PROXY, trigger.listTask().getProxy());
        assertSame(PROXY, trigger.downloadTask(S3Object.builder().key("k").build()).getProxy());
    }
}
