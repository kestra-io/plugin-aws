package io.kestra.plugin.aws.resource;

import org.junit.jupiter.api.Test;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.flows.Flow;
import io.kestra.core.models.validations.ModelValidator;
import io.kestra.core.serializers.YamlParser;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;

@KestraTest
class FetchValidationTest {
    @Inject
    ModelValidator modelValidator;

    @Test
    void flowUsingFetchParsesAndValidates() {
        var flow = new YamlParser().parse("""
            id: aws_resource_fetch
            namespace: company.team

            tasks:
              - id: fetch
                type: io.kestra.plugin.aws.resource.Fetch
                region: us-east-1
                accessKeyId: "{{ secret('AWS_ACCESS_KEY_ID') }}"
                secretKeyId: "{{ secret('AWS_SECRET_ACCESS_KEY') }}"
                viewArn: arn:aws:resource-explorer-2:us-east-1:123456789012:view/inventory/1
                includeTypes:
                  - rds:*
                excludeLabels:
                  purpose: test
                includeDefaults: false
                maxResults: 100
            """, Flow.class, Boolean.TRUE);

        assertThat(flow.getTasks().getFirst(), instanceOf(Fetch.class));
        assertThat(modelValidator.isValid(flow).map(Throwable::getMessage).orElse(""), is(""));
    }
}
