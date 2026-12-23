package io.kestra.plugin.aws.guardduty;

import java.io.BufferedOutputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.net.URI;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import com.google.common.collect.Lists;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.serializers.FileSerde;

import software.amazon.awssdk.core.SdkPojo;
import software.amazon.awssdk.core.util.SdkAutoConstructList;
import software.amazon.awssdk.core.util.SdkAutoConstructMap;
import software.amazon.awssdk.services.guardduty.GuardDutyClient;
import software.amazon.awssdk.services.guardduty.model.Condition;
import software.amazon.awssdk.services.guardduty.model.FindingCriteria;
import software.amazon.awssdk.services.guardduty.model.ListFindingsRequest;
import software.amazon.awssdk.services.guardduty.model.OrderBy;
import software.amazon.awssdk.services.guardduty.model.SortCriteria;

final class GuardDutyService {
    /** GuardDuty accepts and returns at most 50 finding IDs per call. */
    static final int MAX_BATCH_SIZE = 50;
    static final String UPDATED_AT = "updatedAt";

    private GuardDutyService() {
    }

    record FindingIds(List<String> ids, boolean truncated) {
    }

    static List<String> listDetectorIds(GuardDutyClient client) {
        var detectorIds = new ArrayList<String>();
        String nextToken = null;
        do {
            var token = nextToken;
            var response = client.listDetectors(request -> request.nextToken(token));
            detectorIds.addAll(response.detectorIds());
            nextToken = blankToNull(response.nextToken());
        } while (nextToken != null);
        return detectorIds;
    }

    static String resolveDetectorId(RunContext runContext, GuardDutyClient client, Property<String> detectorId) throws IllegalVariableEvaluationException {
        var rDetectorId = runContext.render(detectorId).as(String.class).orElse(null);
        if (rDetectorId != null && !rDetectorId.isBlank()) {
            return rDetectorId;
        }

        var resolved = listDetectorIds(client).stream().findFirst()
            .orElseThrow(() -> new IllegalStateException("No GuardDuty detector found in this region: enable GuardDuty there, or check `region`"));
        runContext.logger().info("Using GuardDuty detector {}", resolved);
        return resolved;
    }

    static ListFindingsRequest.Builder findingsRequest(String detectorId, Map<String, Condition> conditions, OrderBy orderBy) {
        return ListFindingsRequest.builder()
            .detectorId(detectorId)
            .findingCriteria(FindingCriteria.builder().criterion(conditions).build())
            .sortCriteria(SortCriteria.builder().attributeName(UPDATED_AT).orderBy(orderBy).build());
    }

    static FindingIds listFindingIds(GuardDutyClient client, ListFindingsRequest.Builder request, int limit) {
        // a finding updated between two pages can be listed twice
        var ids = new LinkedHashSet<String>();
        String nextToken = null;
        do {
            var response = client.listFindings(request.maxResults(Math.min(MAX_BATCH_SIZE, limit)).nextToken(nextToken).build());
            ids.addAll(response.findingIds());
            nextToken = blankToNull(response.nextToken());
        } while (nextToken != null && ids.size() < limit);

        var truncated = nextToken != null || ids.size() > limit;
        return new FindingIds(ids.stream().limit(limit).toList(), truncated);
    }

    static List<List<String>> batches(List<String> findingIds) {
        return Lists.partition(findingIds, MAX_BATCH_SIZE);
    }

    /**
     * Reads one batch of at most {@link #MAX_BATCH_SIZE} findings, in the order of the given IDs. IDs unknown to GuardDuty are left out.
     */
    static List<Map<String, Object>> getFindings(GuardDutyClient client, String detectorId, List<String> batch) {
        if (batch.isEmpty()) {
            return List.of();
        }
        var findingsById = client.getFindings(request -> request.detectorId(detectorId).findingIds(batch))
            .findings().stream()
            .map(GuardDutyService::toMap)
            .collect(Collectors.toMap(finding -> (String) finding.get("id"), Function.identity(), (first, second) -> first));
        return batch.stream().map(findingsById::get).filter(Objects::nonNull).toList();
    }

    /** Writes the findings to an ION file in internal storage. A lazy stream keeps only one batch in memory. */
    static URI store(RunContext runContext, Stream<Map<String, Object>> findings) throws IOException {
        var tempFile = runContext.workingDir().createTempFile(".ion").toFile();
        try (var out = new BufferedOutputStream(new FileOutputStream(tempFile), FileSerde.BUFFER_SIZE)) {
            for (var iterator = findings.iterator(); iterator.hasNext();) {
                FileSerde.write(out, iterator.next());
            }
        }
        return runContext.storage().putFile(tempFile);
    }

    /** GuardDuty ends its pagination with an empty token, not only with a missing one. */
    static String blankToNull(String token) {
        return token == null || token.isBlank() ? null : token;
    }

    /**
     * Converts an SDK model to a map with the field names of the GuardDuty API, without the fields AWS did not return.
     */
    static Map<String, Object> toMap(SdkPojo pojo) {
        var map = new LinkedHashMap<String, Object>();
        pojo.sdkFields().forEach(field ->
        {
            var value = toValue(field.getValueOrDefault(pojo));
            if (value != null) {
                map.put(field.locationName(), value);
            }
        });
        return map;
    }

    private static Object toValue(Object value) {
        return switch (value) {
            case null -> null;
            case SdkAutoConstructList<?> ignored -> null;
            case SdkAutoConstructMap<?, ?> ignored -> null;
            case SdkPojo pojo -> toMap(pojo);
            case Collection<?> collection -> collection.stream().map(GuardDutyService::toValue).filter(Objects::nonNull).toList();
            case Map<?, ?> entries -> {
                var map = new LinkedHashMap<String, Object>();
                entries.forEach((key, entry) -> map.put(String.valueOf(key), toValue(entry)));
                yield map;
            }
            case Instant instant -> instant.toString();
            default -> value;
        };
    }
}
