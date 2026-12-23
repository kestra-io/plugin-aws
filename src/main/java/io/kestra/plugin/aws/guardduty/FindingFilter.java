package io.kestra.plugin.aws.guardduty;

import java.math.BigDecimal;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import software.amazon.awssdk.services.guardduty.model.Condition;

/**
 * Builds the GuardDuty finding criteria from plain values, so the SDK types are never exposed as task properties.
 */
final class FindingFilter {
    static final int MIN_SEVERITY = 0;
    static final int MAX_SEVERITY = 10;
    static final String SEVERITY = "severity";
    static final String ARCHIVED = "service.archived";
    static final String TYPE = "type";

    private FindingFilter() {
    }

    static Map<String, Condition> conditions(Map<String, Object> criteria, Integer minSeverity, boolean includeArchived) {
        var conditions = new LinkedHashMap<String, Condition>();
        criteria.forEach((field, operators) -> conditions.put(field, condition(field, operators)));

        if (minSeverity != null) {
            if (minSeverity < MIN_SEVERITY || minSeverity > MAX_SEVERITY) {
                throw new IllegalArgumentException("minSeverity must be between " + MIN_SEVERITY + " and " + MAX_SEVERITY + ", got " + minSeverity);
            }
            if (conditions.containsKey(SEVERITY)) {
                throw new IllegalArgumentException("Set either minSeverity or a `severity` condition in criteria, not both");
            }
            conditions.put(SEVERITY, Condition.builder().greaterThanOrEqual(minSeverity.longValue()).build());
        }
        if (!includeArchived) {
            conditions.putIfAbsent(ARCHIVED, anyOf(List.of("false")));
        }
        return conditions;
    }

    static Condition anyOf(List<String> values) {
        return Condition.builder().equalsValue(values).build();
    }

    private static Condition condition(String field, Object operators) {
        if (!(operators instanceof Map<?, ?> byOperator) || byOperator.isEmpty()) {
            throw new IllegalArgumentException("The criteria of `" + field + "` must be a map of operators, for example `{ eq: [\"value\"] }`");
        }
        var builder = Condition.builder();
        byOperator.forEach((operator, value) ->
        {
            switch (String.valueOf(operator)) {
                case "eq", "equals" -> builder.equalsValue(strings(value));
                case "neq", "notEquals" -> builder.notEquals(strings(value));
                case "gt", "greaterThan" -> builder.greaterThan(number(field, operator, value));
                case "gte", "greaterThanOrEqual" -> builder.greaterThanOrEqual(number(field, operator, value));
                case "lt", "lessThan" -> builder.lessThan(number(field, operator, value));
                case "lte", "lessThanOrEqual" -> builder.lessThanOrEqual(number(field, operator, value));
                default -> throw new IllegalArgumentException(
                    "Unknown operator `" + operator + "` in the criteria of `" + field + "`, use eq, neq, gt, gte, lt or lte"
                );
            }
        });
        return builder.build();
    }

    private static List<String> strings(Object value) {
        return value instanceof Collection<?> values
            ? values.stream().map(String::valueOf).toList()
            : List.of(String.valueOf(value));
    }

    private static long number(String field, Object operator, Object value) {
        try {
            return new BigDecimal(String.valueOf(value)).longValueExact();
        } catch (ArithmeticException | NumberFormatException e) {
            throw new IllegalArgumentException("`" + operator + "` in the criteria of `" + field + "` must be a whole number, got " + value, e);
        }
    }
}
