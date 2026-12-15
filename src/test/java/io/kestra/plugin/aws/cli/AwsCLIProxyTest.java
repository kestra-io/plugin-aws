package io.kestra.plugin.aws.cli;

import java.net.Proxy;
import java.util.Map;

import org.junit.jupiter.api.Test;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.plugin.aws.shared.AbstractConnection.AwsProxyConfig;

import jakarta.inject.Inject;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class AwsCLIProxyTest {
    @Inject
    private RunContextFactory runContextFactory;

    private static ProxyConfiguration.ProxyConfigurationBuilder proxy(String address) {
        return ProxyConfiguration.builder()
            .type(Property.ofValue(Proxy.Type.HTTP))
            .address(Property.ofValue(address))
            .port(Property.ofValue(3128));
    }

    private static AwsCLI.AwsCLIBuilder<?, ?> cli() {
        return AwsCLI.builder().id(IdUtils.create()).type(AwsCLI.class.getName());
    }

    @Test
    void urlEncodesCredentialsAndBracketsIpv6() {
        assertEquals("http://proxy:3128", AwsCLI.proxyUrl(new AwsProxyConfig("proxy", 3128, null, null)));
        assertEquals("http://user@proxy:3128", AwsCLI.proxyUrl(new AwsProxyConfig("proxy", 3128, "user", "")));
        assertEquals(
            "http://us%40er:p%40ss%3Aw%2Ford%25%20x@[::1]:3128",
            AwsCLI.proxyUrl(new AwsProxyConfig("::1", 3128, "us@er", "p@ss:w/ord% x"))
        );
    }

    @Test
    void exportsProxyEnvVars() throws Exception {
        var env = cli().proxy(proxy("proxy.example.com").username(Property.ofValue("user")).password(Property.ofValue("p@ss")).build())
            .build().getEnv(runContextFactory.of());

        assertEquals("http://user:p%40ss@proxy.example.com:3128", env.get("HTTPS_PROXY"));
        assertEquals("http://user:p%40ss@proxy.example.com:3128", env.get("HTTP_PROXY"));
        assertEquals("http://user:p%40ss@proxy.example.com:3128", env.get("https_proxy"));
        assertEquals("http://user:p%40ss@proxy.example.com:3128", env.get("http_proxy"));
        assertEquals("169.254.169.254,fd00:ec2::254", env.get("NO_PROXY"));
        assertEquals("169.254.169.254,fd00:ec2::254", env.get("no_proxy"));
    }

    @Test
    void userNoProxyIsKept() throws Exception {
        var upper = cli().proxy(proxy("proxy.example.com").build())
            .env(Map.of("NO_PROXY", "internal"))
            .build().getEnv(runContextFactory.of());
        assertEquals("internal", upper.get("NO_PROXY"));
        assertFalse(upper.containsKey("no_proxy"));

        var lower = cli().proxy(proxy("proxy.example.com").build())
            .env(Map.of("no_proxy", "internal"))
            .build().getEnv(runContextFactory.of());
        assertEquals("internal", lower.get("no_proxy"));
        assertFalse(lower.containsKey("NO_PROXY"));
    }

    @Test
    void userEnvWins() throws Exception {
        var env = cli().proxy(proxy("proxy.example.com").build())
            .env(Map.of("HTTPS_PROXY", "http://mine:1"))
            .build().getEnv(runContextFactory.of());

        assertEquals("http://mine:1", env.get("HTTPS_PROXY"));
        assertEquals("http://proxy.example.com:3128", env.get("HTTP_PROXY"));
        // a user value in either case keeps the whole pair untouched
        assertFalse(env.containsKey("https_proxy"));
        assertEquals("http://proxy.example.com:3128", env.get("http_proxy"));
    }

    @Test
    void userEnvIsRenderedOnce() throws Exception {
        var env = cli().proxy(proxy("proxy.example.com").build())
            .env(Map.of("{{ name }}", "{{ value }}"))
            .build().getEnv(runContextFactory.of(Map.of("name", "HTTPS_PROXY", "value", "{{ name }}")));

        assertEquals("{{ name }}", env.get("HTTPS_PROXY"));
        assertFalse(env.containsKey("https_proxy"));
    }

    @Test
    void userLowercaseEnvWins() throws Exception {
        var env = cli().proxy(proxy("proxy.example.com").build())
            .env(Map.of("http_proxy", "http://mine:1"))
            .build().getEnv(runContextFactory.of());

        assertEquals("http://mine:1", env.get("http_proxy"));
        assertFalse(env.containsKey("HTTP_PROXY"));
        assertEquals("http://proxy.example.com:3128", env.get("HTTPS_PROXY"));
        assertEquals("http://proxy.example.com:3128", env.get("https_proxy"));
    }

    @Test
    void noProxyMeansNoVars() throws Exception {
        var env = cli().build().getEnv(runContextFactory.of());
        assertFalse(env.containsKey("HTTPS_PROXY"));
        assertFalse(env.containsKey("https_proxy"));
        assertFalse(env.containsKey("HTTP_PROXY"));
        assertFalse(env.containsKey("NO_PROXY"));

        var withoutAddress = cli().proxy(ProxyConfiguration.builder().build()).build().getEnv(runContextFactory.of());
        assertFalse(withoutAddress.containsKey("HTTPS_PROXY"));
    }

    @Test
    void invalidProxyFailsLikeSdkClients() {
        var task = cli().proxy(ProxyConfiguration.builder().type(Property.ofValue(Proxy.Type.HTTP)).address(Property.ofValue("proxy")).build()).build();
        assertThrows(IllegalArgumentException.class, () -> task.getEnv(runContextFactory.of()));
    }
}
