package io.kestra.plugin.aws.guardduty;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.aws.shared.AbstractConnection;
import io.kestra.plugin.aws.shared.ConnectionUtils;

import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;
import software.amazon.awssdk.services.guardduty.GuardDutyClient;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
abstract class AbstractGuardDuty extends AbstractConnection {
    protected GuardDutyClient client(RunContext runContext) throws IllegalVariableEvaluationException {
        return ConnectionUtils.configureSyncClient(awsClientConfig(runContext), GuardDutyClient.builder()).build();
    }
}
