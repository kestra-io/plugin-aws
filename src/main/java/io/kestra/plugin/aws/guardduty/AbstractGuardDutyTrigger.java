package io.kestra.plugin.aws.guardduty;

import java.time.Duration;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.triggers.AbstractTrigger;
import io.kestra.core.models.triggers.PollingTriggerInterface;
import io.kestra.plugin.aws.shared.AbstractConnectionInterface;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.*;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
abstract class AbstractGuardDutyTrigger extends AbstractTrigger implements PollingTriggerInterface, AbstractConnectionInterface {
    @Schema(title = "AWS access key ID", description = "Optional static credential. If omitted, the default credentials provider chain is used.")
    @PluginProperty(secret = true, group = "advanced")
    @ToString.Exclude
    protected Property<String> accessKeyId;

    @Schema(title = "AWS secret access key", description = "Pairs with `accessKeyId` for static credentials.")
    @PluginProperty(secret = true, group = "advanced")
    @ToString.Exclude
    protected Property<String> secretKeyId;

    @Schema(title = "AWS session token", description = "Session token for temporary credentials.")
    @PluginProperty(secret = true, group = "connection")
    @ToString.Exclude
    protected Property<String> sessionToken;

    @Schema(title = "AWS region", description = "GuardDuty is a regional service: use one trigger per region.")
    @PluginProperty(group = "connection")
    protected Property<String> region;

    @Schema(title = "Endpoint override", description = "Override the default AWS endpoint URL.")
    @PluginProperty(group = "advanced")
    protected Property<String> endpointOverride;

    @Schema(
        title = "HTTP proxy used by the AWS clients this trigger builds",
        description = """
            Routes the AWS SDK calls made by the clients this trigger builds, including STS, through an HTTP proxy. The proxy is used only when `address` is set, and `port` is then required.
            `type` defaults to `DIRECT` and must be set to `HTTP`: `DIRECT` and `SOCKS` are rejected when `address` is set. When `username` is set, it is sent to the proxy with the optional `password` using Basic authentication.
            When a proxy is set, the JVM proxy properties and the `HTTP_PROXY` / `NO_PROXY` environment variables are ignored.

            ```yaml
            proxy:
              type: HTTP
              address: proxy.example.com
              port: 3128
              username: "{{ secret('PROXY_USERNAME') }}"
              password: "{{ secret('PROXY_PASSWORD') }}"
            ```"""
    )
    @PluginProperty(group = "connection")
    @ToString.Exclude
    protected ProxyConfiguration proxy;

    @Schema(title = "STS role ARN", description = "IAM role ARN to assume via STS before making API calls.")
    @PluginProperty(secret = true, group = "advanced")
    @ToString.Exclude
    protected Property<String> stsRoleArn;

    @Schema(title = "STS role external ID", description = "External ID to pass when assuming the STS role.")
    @PluginProperty(secret = true, group = "advanced")
    @ToString.Exclude
    protected Property<String> stsRoleExternalId;

    @Schema(title = "STS role session name", description = "Session name to use when assuming the STS role.")
    @PluginProperty(group = "advanced")
    protected Property<String> stsRoleSessionName;

    @Schema(title = "STS endpoint override", description = "Override the default STS endpoint URL.")
    @PluginProperty(group = "advanced")
    protected Property<String> stsEndpointOverride;

    @Schema(title = "STS role session duration", description = "Duration of the assumed role session. Default PT15M.")
    @PluginProperty(group = "execution")
    @Builder.Default
    protected Property<Duration> stsRoleSessionDuration = Property.ofValue(AbstractConnectionInterface.AWS_MIN_STS_ROLE_SESSION_DURATION);
}
