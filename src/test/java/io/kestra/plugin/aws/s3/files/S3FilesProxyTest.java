package io.kestra.plugin.aws.s3.files;

import java.net.Proxy;

import org.junit.jupiter.api.Test;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.plugin.aws.LoopbackProxy;

import jakarta.inject.Inject;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@KestraTest
class S3FilesProxyTest {
    private static final String STS_RESPONSE = """
        <AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><AssumeRoleResult><Credentials>\
        <AccessKeyId>ASIAEXAMPLE</AccessKeyId><SecretAccessKey>secret</SecretAccessKey><SessionToken>token</SessionToken>\
        <Expiration>2099-01-01T00:00:00Z</Expiration></Credentials></AssumeRoleResult></AssumeRoleResponse>""";

    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void signedRequestAndStsAssumeRoleGoThroughProxy() throws Exception {
        try (
            var proxy = new LoopbackProxy(
                "user", "secret", request -> request.body().contains("Action=AssumeRole")
                    ? STS_RESPONSE
                    : "{\"fileSystemId\":\"fs-1\",\"status\":\"creating\"}"
            )
        ) {
            var task = CreateFileSystem.builder()
                .id(IdUtils.create())
                .type(CreateFileSystem.class.getName())
                .region(Property.ofValue("us-east-1"))
                .accessKeyId(Property.ofValue("ak"))
                .secretKeyId(Property.ofValue("sk"))
                .stsRoleArn(Property.ofValue("arn:aws:iam::123456789012:role/test"))
                // not resolvable: both calls can only succeed through the proxy
                .stsEndpointOverride(Property.ofValue("http://sts.proxy-test.invalid"))
                .endpointOverride(Property.ofValue("http://s3files.proxy-test.invalid"))
                .proxy(
                    ProxyConfiguration.builder()
                        .type(Property.ofValue(Proxy.Type.HTTP))
                        .address(Property.ofValue("127.0.0.1"))
                        .port(Property.ofValue(proxy.port()))
                        .username(Property.ofValue("user"))
                        .password(Property.ofValue("secret"))
                        .build()
                )
                .bucket(Property.ofValue("arn:aws:s3:::my-bucket"))
                .roleArn(Property.ofValue("arn:aws:iam::123456789012:role/fs"))
                .build();

            var output = task.run(runContextFactory.of());

            assertEquals("fs-1", output.getFileSystemId());
            assertTrue(proxy.seen().stream().anyMatch(s -> s.target().startsWith("http://sts.proxy-test.invalid")));
            assertTrue(proxy.seen().stream().anyMatch(s -> s.target().startsWith("http://s3files.proxy-test.invalid")));
        }
    }
}
