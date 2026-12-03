package io.kestra.plugin.aws.s3;

import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.github.tomakehurst.wiremock.WireMockServer;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;

import jakarta.inject.Inject;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.getRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.options;

@KestraTest
class DownloadPathStyleTest {
    @Inject
    private RunContextFactory runContextFactory;

    private WireMockServer server;

    @BeforeEach
    void start() {
        server = new WireMockServer(options().dynamicPort());
        server.start();
    }

    @AfterEach
    void stop() {
        server.stop();
    }

    @Test
    void multipleFilesListingUsesPathStyle() throws Exception {
        server.stubFor(
            get(urlPathEqualTo("/my-bucket")).willReturn(
                aResponse().withStatus(200).withBody(
                    "<ListBucketResult><KeyCount>0</KeyCount><IsTruncated>false</IsTruncated></ListBucketResult>"
                )
            )
        );

        var download = Download.builder()
            .id(IdUtils.create())
            .type(Download.class.getName())
            .bucket(Property.ofValue("my-bucket"))
            .prefix(Property.ofValue("folder/"))
            .endpointOverride(Property.ofValue(server.baseUrl()))
            .accessKeyId(Property.ofValue("test"))
            .secretKeyId(Property.ofValue("test"))
            .region(Property.ofValue("us-east-1"))
            .forcePathStyle(Property.ofValue(true))
            .build();

        download.run(TestsUtils.mockRunContext(runContextFactory, download, Map.of()));

        server.verify(1, getRequestedFor(urlPathEqualTo("/my-bucket")));
    }
}
