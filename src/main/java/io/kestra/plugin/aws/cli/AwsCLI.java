package io.kestra.plugin.aws.cli;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import com.google.common.annotations.VisibleForTesting;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.*;
import io.kestra.core.models.tasks.runners.TaskRunner;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.aws.shared.AbstractConnection;
import io.kestra.plugin.scripts.exec.scripts.models.DockerOptions;
import io.kestra.plugin.scripts.exec.scripts.models.ScriptOutput;
import io.kestra.plugin.scripts.exec.scripts.runners.CommandsWrapper;
import io.kestra.plugin.scripts.runner.docker.Docker;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Execute AWS CLI commands in a task",
    description = """
        Runs one or more AWS CLI statements inside the configured task runner (default Docker with amazon/aws-cli).
        Exports rendered AWS credentials/region to the process env, honors stsRole* fields, and sets AWS_DEFAULT_OUTPUT to outputFormat (default json).
        Use outputFiles to persist generated files.
        When `proxy` is set, it is exported as `HTTPS_PROXY` / `https_proxy` and `HTTP_PROXY` / `http_proxy`; a pair that `env` already sets in either case is kept.
        `NO_PROXY` / `no_proxy` are also exported, unless `env` sets either of them, with only the EC2 instance metadata endpoints (`169.254.169.254,fd00:ec2::254`).
        This replaces an inherited value (Process runner) that could bypass the proxy, while instance-role credentials are still fetched directly.
        The task runner runs the CLI in a container by default, so `localhost` or `127.0.0.1` as `proxy.address` points to the container itself, not to the worker host."""
)
@Plugin(
    examples = {
        @Example(
            title = "Run a simple AWS CLI command and capture the output",
            full = true,
            code = """
                id: aws_cli
                namespace: company.team
                tasks:
                  - id: cli
                    type: io.kestra.plugin.aws.cli.AwsCLI
                    accessKeyId: "{{ secret('AWS_ACCESS_KEY_ID') }}"
                    secretKeyId: "{{ secret('AWS_SECRET_ACCESS_KEY') }}"
                    region: "us-east-1"
                    commands:
                      - aws sts get-caller-identity | tr -d ' \\n' | xargs -0 -I {} echo '::{"outputs":{}}::'"""
        ),
        @Example(
            title = "Create a simple S3 bucket",
            full = true,
            code = """
                id: aws_cli
                namespace: company.team

                tasks:
                  - id: cli
                    type: io.kestra.plugin.aws.cli.AwsCLI
                    accessKeyId: "{{ secret('AWS_ACCESS_KEY_ID') }}"
                    secretKeyId: "{{ secret('AWS_SECRET_KEY_ID') }}"
                    region: "eu-central-1"
                    commands:
                      - aws s3 mb s3://test-bucket
                """
        ),
        @Example(
            title = "List all S3 buckets as the task's output",
            full = true,
            code = """
                id: aws_cli
                namespace: company.team

                tasks:
                  - id: cli
                    type: io.kestra.plugin.aws.cli.AwsCLI
                    accessKeyId: "{{ secret('AWS_ACCESS_KEY_ID') }}"
                    secretKeyId: "{{ secret('AWS_SECRET_KEY_ID') }}"
                    region: "eu-central-1"
                    commands:
                      - aws s3api list-buckets | tr -d ' \\n' | xargs -0 -I {} echo '::{"outputs":{}}::'
                """
        ),
        @Example(
            full = true,
            title = "List clusters on AWS using the AWS CLI",
            code = """
                id: awscli-list-ecs-clusters
                namespace: company.team

                tasks:
                  - id: awscli
                    type: io.kestra.plugin.aws.cli.AwsCLI
                    accessKeyId: "{{ secret('AWS_ACCESS_KEY_ID') }}"
                    secretKeyId: "{{ secret('AWS_SECRET_ACCESS_KEY') }}"
                    region: us-east-1
                    outputFiles:
                      - output.json
                    commands:
                      - aws ecs list-clusters --query 'clusterArns[*]'
                      - aws ecs list-clusters > output.json
                """
        )
    }
)
public class AwsCLI extends AbstractConnection implements RunnableTask<ScriptOutput>, NamespaceFilesInterface, InputFilesInterface, OutputFilesInterface {
    private static final String DEFAULT_IMAGE = "amazon/aws-cli";
    // botocore sends instance metadata calls through HTTP(S)_PROXY unless NO_PROXY lists them, unlike the SDK clients.
    static final String IMDS_NO_PROXY = "169.254.169.254,fd00:ec2::254";

    @Schema(
        title = "AWS CLI commands",
        description = "Shell fragments executed in order with /bin/sh -c; include aws ... and any needed piped tooling."
    )
    @PluginProperty(group = "main")
    @NotNull
    protected Property<List<String>> commands;

    @Schema(
        title = "Extra environment variables",
        description = "Merged into the process environment alongside AWS credentials and AWS_DEFAULT_OUTPUT."
    )
    @PluginProperty(
        group = "execution",
        additionalProperties = String.class,
        dynamic = true
    )
    protected Map<String, String> env;

    @Schema(
        title = "Deprecated Docker options",
        description = "Use taskRunner instead; retained for backward compatibility."
    )
    @PluginProperty(group = "deprecated")
    @Deprecated
    private DockerOptions docker;

    @Schema(
        title = "Task runner",
        description = "Runner implementation for executing the CLI; defaults to Docker runner."
    )
    @PluginProperty(group = "execution")
    @Builder.Default
    @Valid
    private TaskRunner<?> taskRunner = Docker.instance();

    @Schema(
        title = "Container image",
        description = "Image used when the runner is container-based; default amazon/aws-cli."
    )
    @PluginProperty(dynamic = true, group = "execution")
    @Builder.Default
    private String containerImage = DEFAULT_IMAGE;

    @Schema(
        title = "AWS CLI output format",
        description = "Sets AWS_DEFAULT_OUTPUT; default json. CLI flags still take precedence."
    )
    @PluginProperty(group = "processing")
    @Builder.Default
    protected OutputFormat outputFormat = OutputFormat.JSON;

    @PluginProperty(group = "source")
    @Schema(title = "Namespace files")
    private NamespaceFiles namespaceFiles;

    @PluginProperty(group = "source")
    @Schema(title = "Input files")
    private Object inputFiles;

    @PluginProperty(group = "destination")
    @Schema(title = "Output files")
    private Property<List<String>> outputFiles;

    @PluginProperty(group = "connection")
    @Schema(title = "Sts credential source")
    private CredentialSource stsCredentialSource;

    @Override
    public ScriptOutput run(RunContext runContext) throws Exception {
        List<String> allCommands = new ArrayList<>();

        // hack for missing env vars supports: https://github.com/aws/aws-cli/issues/5639
        if (this.stsRoleArn != null) {
            allCommands.add("aws configure set role_arn " + runContext.render(this.stsRoleArn).as(String.class).orElseThrow());
        }

        if (this.stsRoleSessionName != null) {
            allCommands.add("aws configure set role_session_name " + runContext.render(this.stsRoleSessionName).as(String.class).orElseThrow());
        }

        if (this.stsRoleExternalId != null) {
            allCommands.add("aws configure set external_id " + runContext.render(this.stsRoleExternalId).as(String.class).orElseThrow());
        }

        if (this.stsRoleSessionDuration != null) {
            allCommands.add("aws configure set duration_seconds " + runContext.render(stsRoleSessionDuration).as(Duration.class).orElseThrow().getSeconds());
        }

        if (this.stsCredentialSource != null) {
            allCommands.add("aws configure set credential_source " + this.stsCredentialSource.value);
        }

        allCommands.addAll(runContext.render(this.commands).asList(String.class));

        var renderedOutputFiles = runContext.render(outputFiles).asList(String.class);

        CommandsWrapper commands = new CommandsWrapper(runContext)
            .withWarningOnStdErr(true)
            .withDockerOptions(injectDefaults(getDocker()))
            .withTaskRunner(this.taskRunner)
            .withContainerImage(runContext.render(this.containerImage))
            .withInterpreter(Property.ofValue(List.of("/bin/sh", "-c")))
            .withCommands(Property.ofValue(allCommands))
            .withEnv(this.getEnv(runContext))
            .withNamespaceFiles(namespaceFiles)
            .withInputFiles(inputFiles)
            .withOutputFiles(renderedOutputFiles.isEmpty() ? null : renderedOutputFiles);

        return commands.run();
    }

    private DockerOptions injectDefaults(DockerOptions original) {
        if (original == null) {
            return null;
        }

        var builder = original.toBuilder();
        if (original.getImage() == null) {
            builder.image(DEFAULT_IMAGE);
        }
        if (original.getEntryPoint() == null || original.getEntryPoint().isEmpty()) {
            builder.entryPoint(List.of(""));
        }

        return builder.build();
    }

    @VisibleForTesting
    Map<String, String> getEnv(RunContext runContext) throws IllegalVariableEvaluationException {
        Map<String, String> envs = new HashMap<>();

        if (this.accessKeyId != null) {
            envs.put("AWS_ACCESS_KEY_ID", runContext.render(this.accessKeyId).as(String.class).orElseThrow());
        }

        if (this.secretKeyId != null) {
            envs.put("AWS_SECRET_ACCESS_KEY", runContext.render(this.secretKeyId).as(String.class).orElseThrow());
        }

        if (this.region != null) {
            envs.put("AWS_DEFAULT_REGION", runContext.render(this.region).as(String.class).orElseThrow());
        }

        if (this.sessionToken != null) {
            envs.put("AWS_SESSION_TOKEN", runContext.render(this.sessionToken).as(String.class).orElseThrow());
        }

        if (this.endpointOverride != null) {
            envs.put("AWS_ENDPOINT_URL", runContext.render(this.endpointOverride).as(String.class).orElseThrow());
        }

        envs.put("AWS_DEFAULT_OUTPUT", this.outputFormat.toString());

        // Reuse the lib rendering so proxy validation is identical to the SDK clients. The URL carries credentials: never log it.
        var rProxy = this.awsClientConfig(runContext).proxy();
        if (rProxy != null) {
            var proxyUrl = proxyUrl(rProxy);
            // Either case set by the user wins for that pair, so a user-provided value is never overridden by ours.
            for (var name : List.of("HTTPS_PROXY", "HTTP_PROXY")) {
                if (this.env == null || !(this.env.containsKey(name) || this.env.containsKey(name.toLowerCase()))) {
                    envs.put(name, proxyUrl);
                    envs.put(name.toLowerCase(), proxyUrl);
                }
            }
            // The Process runner inherits the worker NO_PROXY: replace it, unless the user chose a value, keeping only instance metadata direct.
            if (this.env == null || !(this.env.containsKey("NO_PROXY") || this.env.containsKey("no_proxy"))) {
                envs.put("NO_PROXY", IMDS_NO_PROXY);
                envs.put("no_proxy", IMDS_NO_PROXY);
            }
        }

        if (this.env != null) {
            envs.putAll(this.env);
        }

        return envs;
    }

    static String proxyUrl(AwsProxyConfig proxy) {
        var url = new StringBuilder("http://");
        if (proxy.username() != null) {
            url.append(encode(proxy.username()));
            if (proxy.password() != null && !proxy.password().isEmpty()) {
                url.append(':').append(encode(proxy.password()));
            }
            url.append('@');
        }
        // The lib strips the brackets of an IPv6 literal, the URL needs them back.
        var host = proxy.host().contains(":") ? "[" + proxy.host() + "]" : proxy.host();
        return url.append(host).append(':').append(proxy.port()).toString();
    }

    private static String encode(String value) {
        // URLEncoder targets form encoding: a space must be %20 in a URL userinfo.
        return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
    }

    public enum CredentialSource {
        ENVIRONMENT("Environment"),
        EC2_INSTANCE_METADATA("Ec2InstanceMetadata"),
        ECS_CONTAINER("EcsContainer");

        @Schema(title = "Value")
        private final String value;

        CredentialSource(String value) {
            this.value = value;
        }
    }

    public enum OutputFormat {
        JSON,
        TEXT,
        TABLE,
        YAML;

        @Override
        public String toString() {
            return super.toString().toLowerCase();
        }
    }
}
