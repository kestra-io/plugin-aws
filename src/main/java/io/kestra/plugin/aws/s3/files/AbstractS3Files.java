package io.kestra.plugin.aws.s3.files;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;

import io.kestra.core.runners.RunContext;
import io.kestra.plugin.aws.shared.AbstractConnection;
import io.kestra.plugin.aws.shared.ConnectionUtils;

import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.signer.Aws4Signer;
import software.amazon.awssdk.auth.signer.params.Aws4SignerParams;
import software.amazon.awssdk.http.ExecutableHttpRequest;
import software.amazon.awssdk.http.HttpExecuteRequest;
import software.amazon.awssdk.http.HttpExecuteResponse;
import software.amazon.awssdk.http.SdkHttpClient;
import software.amazon.awssdk.http.SdkHttpFullRequest;
import software.amazon.awssdk.http.SdkHttpMethod;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.utils.SdkAutoCloseable;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
public abstract class AbstractS3Files extends AbstractConnection {

    private static final String S3_FILES_SERVICE = "s3files";

    // HTTP request execution

    /**
     * @param runContext Kestra run context used for rendering properties
     * @param method HTTP method (GET, PUT, POST, DELETE)
     * @param path API path, e.g. {@code "/filesystems"} or
     *        {@code "/filesystems/fs-abc/mounttargets"}
     * @param body request body bytes; {@code null} for bodyless methods (GET/DELETE)
     * @return {@link S3FilesService.Response} containing the HTTP status and raw JSON body
     * @throws RuntimeException if the API returns a non-2xx status code
     */
    protected S3FilesService.Response executeRequest(
        RunContext runContext,
        SdkHttpMethod method,
        String path,
        byte[] body) throws Exception {

        AbstractConnection.AwsClientConfig cfg = this.awsClientConfig(runContext);

        String regionStr = cfg.region();
        if (regionStr == null) {
            throw new IllegalArgumentException("region is required for S3 Files tasks");
        }
        Region region = Region.of(regionStr);

        String serviceHost = S3_FILES_SERVICE + "." + regionStr + ".amazonaws.com";

        String baseUrl;
        String hostHeader;
        if (cfg.endpointOverride() != null) {
            baseUrl = cfg.endpointOverride().replaceAll("/$", "");
            URI overrideUri = URI.create(cfg.endpointOverride());
            hostHeader = overrideUri.getPort() > 0
                ? overrideUri.getHost() + ":" + overrideUri.getPort()
                : overrideUri.getHost();
        } else {
            baseUrl = "https://" + serviceHost;
            hostHeader = serviceHost;
        }

        URI requestUri = URI.create(baseUrl + path);

        byte[] bodyBytes = (body != null) ? body : new byte[0];

        SdkHttpFullRequest.Builder requestBuilder = SdkHttpFullRequest.builder()
            .method(method)
            .uri(requestUri)
            .putHeader("Content-Type", "application/json")
            .putHeader("Host", hostHeader);

        if (bodyBytes.length > 0) {
            requestBuilder.contentStreamProvider(() -> new ByteArrayInputStream(bodyBytes));
        }

        SdkHttpFullRequest unsignedRequest = requestBuilder.build();

        // The provider may own an STS client: close it once the credentials are resolved.
        AwsCredentials credentials;
        var provider = ConnectionUtils.credentialsProvider(cfg);
        try {
            credentials = provider.resolveCredentials();
        } finally {
            if (provider instanceof SdkAutoCloseable closeable) {
                closeable.close();
            }
        }

        Aws4SignerParams signerParams = Aws4SignerParams.builder()
            .awsCredentials(credentials)
            .signingName(S3_FILES_SERVICE)
            .signingRegion(region)
            .build();

        // TODO: replace Aws4Signer (deprecated) with the generated s3files SDK client once published to Maven Central
        SdkHttpFullRequest signedRequest = Aws4Signer.create().sign(unsignedRequest, signerParams);

        try (SdkHttpClient httpClient = ConnectionUtils.apacheHttpClientBuilder(cfg).build()) {
            ExecutableHttpRequest executableRequest = httpClient.prepareRequest(
                HttpExecuteRequest.builder()
                    .request(signedRequest)
                    .contentStreamProvider(
                        bodyBytes.length > 0
                            ? () -> new ByteArrayInputStream(bodyBytes)
                            : null
                    )
                    .build()
            );

            HttpExecuteResponse response = executableRequest.call();
            int statusCode = response.httpResponse().statusCode();

            String responseBody = "";
            if (response.responseBody().isPresent()) {
                try (InputStream is = response.responseBody().get()) {
                    responseBody = new String(is.readAllBytes(), StandardCharsets.UTF_8);
                }
            }

            if (statusCode < 200 || statusCode >= 300) {
                throw new RuntimeException(
                    "S3 Files API error [HTTP " + statusCode + "]: " + responseBody
                );
            }

            return new S3FilesService.Response(statusCode, responseBody);
        }
    }
}
