package io.kestra.plugin.aws.guardduty;

import java.io.File;
import java.io.IOException;
import java.net.Proxy;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;

import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.client.MappingBuilder;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.conditions.ConditionContext;
import io.kestra.core.models.executions.Execution;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.triggers.StatefulTriggerService;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.serializers.FileSerde;
import io.kestra.core.storages.kv.KVValueAndMetadata;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;

import jakarta.inject.Inject;

import static com.github.tomakehurst.wiremock.client.WireMock.*;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.options;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.spy;

/** Runs the trigger with the real GuardDuty client against WireMock, and the real namespace KV store for its state. */
@KestraTest
class TriggerTest {
    private static final String FINDINGS = "/detector/d-1/findings";
    private static final Instant T0 = Instant.parse("2026-10-20T12:00:00Z");

    @Inject
    RunContextFactory runContextFactory;

    private WireMockServer server;

    private record Finding(String id, Instant updatedAt) {
    }

    @BeforeEach
    void start() {
        server = new WireMockServer(options().dynamicPort());
        server.start();
        server.stubFor(get(urlPathEqualTo("/detector")).willReturn(okJson("{\"detectorIds\":[\"d-1\"]}")));
    }

    @AfterEach
    void stop() {
        server.stop();
    }

    @Test
    void givenFirstPoll_whenEvaluate_thenReadsFromNowWithFilters() throws Exception {
        stub();
        var trigger = trigger()
            .minSeverity(Property.ofValue(9))
            .findingTypes(Property.ofValue(List.of("Recon:EC2/Portscan")))
            .build();

        assertThat(evaluate(trigger, context(trigger), T0), is(Optional.empty()));

        verifyWindow(T0);
        server.verify(
            postRequestedFor(urlPathEqualTo(FINDINGS))
                .withRequestBody(matchingJsonPath("$.findingCriteria.criterion.severity.greaterThanOrEqual", equalTo("9")))
                .withRequestBody(matchingJsonPath("$.findingCriteria.criterion.type.equals[0]", equalTo("Recon:EC2/Portscan")))
                .withRequestBody(matchingJsonPath("$.findingCriteria.criterion['service.archived'].equals[0]", equalTo("false")))
                .withRequestBody(matchingJsonPath("$.sortCriteria.orderBy", equalTo("ASC")))
        );
    }

    @Test
    void givenFindings_whenEvaluateAgain_thenOnlyNewAndUpdatedFindingsFire() throws Exception {
        var trigger = trigger().build();
        var context = context(trigger);
        stub();
        evaluate(trigger, context, T0);

        stub(new Finding("a", minutes(1)), new Finding("b", minutes(1)));
        var first = evaluate(trigger, context, minutes(5));
        assertThat(ids(first), contains("a", "b"));
        assertThat(first.orElseThrow().getTrigger().getVariables().get("count"), is(2));

        assertThat(evaluate(trigger, context, minutes(10)), is(Optional.empty()));

        // c has the timestamp of findings already reported, and a was updated
        stub(new Finding("b", minutes(1)), new Finding("c", minutes(1)), new Finding("a", minutes(12)));
        assertThat(ids(evaluate(trigger, context, minutes(15))), contains("c", "a"));
    }

    @Test
    void givenFindings_whenEvaluate_thenStoresThemInAFileInsteadOfTheExecution() throws Exception {
        var trigger = trigger().build();
        var context = context(trigger);
        stub();
        evaluate(trigger, context, T0);
        stub(new Finding("a", minutes(1)), new Finding("b", minutes(2)));

        var variables = evaluate(trigger, context, minutes(5)).orElseThrow().getTrigger().getVariables();

        // Kestra 2.x refuses a trigger event above 1 MiB, so the full findings must stay out of it
        assertThat(variables.keySet(), containsInAnyOrder("uri", "ids", "count"));
        try (var file = context.getKey().getRunContext().storage().getFile(URI.create(variables.get("uri").toString()))) {
            var stored = FileSerde.readAll(file, Map.class).collectList().block();
            assertThat(stored.stream().map(finding -> finding.get("id")).toList(), contains("a", "b"));
            assertThat(stored.getFirst().get("severity"), is(9.1));
        }
    }

    @Test
    void givenStorageFails_whenEvaluate_thenFindingsAreReportedByTheNextPoll() throws Exception {
        var trigger = trigger().build();
        var context = context(trigger);
        stub();
        evaluate(trigger, context, T0);
        stub(new Finding("a", minutes(1)));
        var runContext = spy(context.getKey().getRunContext());
        var storage = spy(runContext.storage());
        doReturn(storage).when(runContext).storage();
        doThrow(new IOException("storage is down")).when(storage).putFile(ArgumentMatchers.any(File.class));
        var failing = Map.entry(context.getKey().withRunContext(runContext), context.getValue());

        var error = assertThrows(IOException.class, () -> evaluate(trigger, failing, minutes(5)));

        assertThat(error.getMessage(), is("storage is down"));
        assertThat(ids(evaluate(trigger, context, minutes(10))), contains("a"));
    }

    @Test
    void givenLookbackOutOfBounds_whenEvaluate_thenFails() throws Exception {
        for (var lookback : List.of(Duration.ofSeconds(-1), Duration.ofDays(1).plusSeconds(1))) {
            var trigger = trigger().lookback(Property.ofValue(lookback)).build();
            var context = context(trigger);

            var error = assertThrows(IllegalArgumentException.class, () -> evaluate(trigger, context, T0));

            assertThat(error.getMessage(), containsString("lookback must be between"));
        }
        stub();
        var longest = trigger().lookback(Property.ofValue(Duration.ofDays(1))).build();
        assertThat(evaluate(longest, context(longest), T0), is(Optional.empty()));
    }

    @Test
    void givenLookback_whenEvaluate_thenReadsAgainButNeverBeforeTheFirstPoll() throws Exception {
        var trigger = trigger().lookback(Property.ofValue(Duration.ofMinutes(10))).build();
        var context = context(trigger);
        stub();
        evaluate(trigger, context, T0);

        evaluate(trigger, context, minutes(5));
        verifyWindow(T0);

        evaluate(trigger, context, minutes(30));
        server.resetRequests();
        // the window follows the previous poll, so nothing is missed when Kestra was down for hours
        evaluate(trigger, context, minutes(600));
        verifyWindow(minutes(20));
    }

    @Test
    void givenFindingsOlderThanTheWindow_whenEvaluate_thenForgetsThem() throws Exception {
        var trigger = trigger().lookback(Property.ofValue(Duration.ofMinutes(10))).build();
        var context = context(trigger);
        stub();
        evaluate(trigger, context, T0);
        stub(new Finding("a", minutes(1)));
        evaluate(trigger, context, minutes(5));
        assertThat(state(trigger, context), containsInAnyOrder("a", Trigger.WINDOW_START));

        stub();
        evaluate(trigger, context, minutes(30));

        assertThat(state(trigger, context), contains(Trigger.WINDOW_START));
    }

    @Test
    void givenMoreFindingsThanMaxResults_whenEvaluate_thenNextPollsReportTheOthers() throws Exception {
        var trigger = trigger().maxResults(Property.ofValue(2)).lookback(Property.ofValue(Duration.ZERO)).build();
        var context = context(trigger);
        stub();
        evaluate(trigger, context, T0);

        // a, b and c share a timestamp, so the second poll has to read it again
        stub(new Finding("a", minutes(1)), new Finding("b", minutes(1)), new Finding("c", minutes(1)), new Finding("d", minutes(2)));
        assertThat(ids(evaluate(trigger, context, minutes(5))), contains("a", "b"));
        server.resetRequests();
        assertThat(ids(evaluate(trigger, context, minutes(10))), contains("c", "d"));
        verifyWindow(minutes(1));
        assertThat(evaluate(trigger, context, minutes(15)), is(Optional.empty()));
    }

    @Test
    void givenFindingUpdatedWhileReading_whenStoppedAtMaxResults_thenUnreadFindingsStayInTheWindow() throws Exception {
        var trigger = trigger().maxResults(Property.ofValue(1)).lookback(Property.ofValue(Duration.ZERO)).build();
        var context = context(trigger);
        stub();
        evaluate(trigger, context, T0);

        // listed first, but updated again before GetFindings reads it
        stub(new Finding("a", minutes(299)), new Finding("b", minutes(2)));
        assertThat(ids(evaluate(trigger, context, minutes(300))), contains("a"));
        server.resetRequests();
        stub(new Finding("b", minutes(2)), new Finding("a", minutes(299)));

        assertThat(ids(evaluate(trigger, context, minutes(305))), contains("b"));
        verifyWindow(minutes(2));
    }

    @Test
    void givenLateOldFindingAtTheLimit_whenEvaluate_thenWindowNeverMovesBack() throws Exception {
        var trigger = trigger().maxResults(Property.ofValue(1)).lookback(Property.ofValue(Duration.ofMinutes(10))).build();
        var context = context(trigger);
        stub();
        evaluate(trigger, context, T0);
        evaluate(trigger, context, minutes(60));

        stub(new Finding("late", minutes(51)));
        assertThat(ids(evaluate(trigger, context, minutes(65))), contains("late"));
        server.resetRequests();
        evaluate(trigger, context, minutes(70));

        verifyWindow(minutes(50));
    }

    @Test
    void givenAwsError_whenEvaluate_thenFindingsAreReportedByTheNextPoll() throws Exception {
        var trigger = trigger().build();
        var context = context(trigger);
        stub();
        evaluate(trigger, context, T0);

        stub(new Finding("a", minutes(1)));
        server.stubFor(post(urlPathEqualTo(FINDINGS + "/get")).willReturn(aResponse().withStatus(400).withBody("{\"message\":\"bad\"}")));
        assertThrows(Exception.class, () -> evaluate(trigger, context, minutes(5)));

        stub(new Finding("a", minutes(1)));
        assertThat(ids(evaluate(trigger, context, minutes(10))), contains("a"));
    }

    @Test
    void givenFirstPollFails_whenEvaluateAgain_thenReadsFromTheFirstPoll() throws Exception {
        var trigger = trigger().build();
        var context = context(trigger);
        server.stubFor(post(urlPathEqualTo(FINDINGS)).willReturn(aResponse().withStatus(400).withBody("{\"message\":\"bad\"}")));
        assertThrows(Exception.class, () -> evaluate(trigger, context, T0));
        server.resetRequests();

        stub(new Finding("a", minutes(1)));

        assertThat(ids(evaluate(trigger, context, minutes(5))), contains("a"));
        verifyWindow(T0);
    }

    @Test
    void givenTwoPages_whenFindingIsUpdatedBetweenThem_thenReportsItOnceWithItsLatestContent() throws Exception {
        var trigger = trigger().detectorId(Property.ofValue("d-1")).build();
        var context = context(trigger);
        stub();
        evaluate(trigger, context, T0);

        stubPage(post(urlPathEqualTo(FINDINGS)), "page-2", "a", "b");
        stubPage(post(urlPathEqualTo(FINDINGS)).withRequestBody(matchingJsonPath("$.nextToken", equalTo("page-2"))), "", "c", "a");
        stubGet("a", new Finding("a", minutes(1)), new Finding("b", minutes(1)));
        stubGet("c", new Finding("c", minutes(2)), new Finding("a", minutes(3)));
        var execution = evaluate(trigger, context, minutes(5));

        assertThat(ids(execution), contains("b", "c", "a"));
        server.verify(0, getRequestedFor(urlPathEqualTo("/detector")));
    }

    @Test
    void givenUnreadableState_whenEvaluate_thenFailsInsteadOfStartingOver() throws Exception {
        var trigger = trigger().stateKey(Property.ofValue("guardduty_state")).build();
        var context = context(trigger);
        var runContext = context.getKey().getRunContext();
        runContext.namespaceKv(runContext.flowInfo().namespace()).put("guardduty_state", new KVValueAndMetadata(null, "not a state"));

        var error = assertThrows(IllegalStateException.class, () -> evaluate(trigger, context, T0));

        assertThat(error.getMessage(), containsString("guardduty_state"));
    }

    @Test
    void givenProxy_whenBuildClientConfig_thenProxyIsForwarded() throws Exception {
        var trigger = trigger()
            .proxy(
                ProxyConfiguration.builder()
                    .type(Property.ofValue(Proxy.Type.HTTP))
                    .address(Property.ofValue("proxy.example.com"))
                    .port(Property.ofValue(3128))
                    .build()
            )
            .build();

        var proxy = trigger.awsClientConfig(runContextFactory.of()).proxy();

        assertThat(proxy.host(), is("proxy.example.com"));
        assertThat(proxy.port(), is(3128));
    }

    private Trigger.TriggerBuilder<?, ?> trigger() {
        return Trigger.builder()
            .id(IdUtils.create())
            .type(Trigger.class.getName())
            .region(Property.ofValue("eu-west-1"))
            .accessKeyId(Property.ofValue("test"))
            .secretKeyId(Property.ofValue("test"))
            .endpointOverride(Property.ofValue(server.baseUrl()));
    }

    private Map.Entry<ConditionContext, io.kestra.core.models.triggers.Trigger> context(Trigger trigger) throws Exception {
        return TestsUtils.mockTrigger(runContextFactory, trigger);
    }

    /** Each call uses a new instance, so everything the trigger remembers comes from the KV store. */
    private static Optional<Execution> evaluate(Trigger trigger, Map.Entry<ConditionContext, io.kestra.core.models.triggers.Trigger> context, Instant now)
        throws Exception {
        var spy = spy(trigger);
        doReturn(now).when(spy).now();
        return spy.evaluate(context.getKey(), context.getValue());
    }

    private static Instant minutes(int minutes) {
        return T0.plus(Duration.ofMinutes(minutes));
    }

    @SuppressWarnings("unchecked")
    private static List<String> ids(Optional<Execution> execution) {
        return (List<String>) execution.orElseThrow().getTrigger().getVariables().get("ids");
    }

    private static List<String> state(Trigger trigger, Map.Entry<ConditionContext, io.kestra.core.models.triggers.Trigger> context) {
        var key = StatefulTriggerService.defaultKey(context.getValue().getNamespace(), context.getValue().getFlowId(), trigger.getId());
        return List.copyOf(StatefulTriggerService.readState(context.getKey().getRunContext(), key, Optional.empty()).keySet());
    }

    private void verifyWindow(Instant start) {
        server.verify(
            moreThanOrExactly(1),
            postRequestedFor(urlPathEqualTo(FINDINGS))
                .withRequestBody(
                    matchingJsonPath("$.findingCriteria.criterion.updatedAt.greaterThanOrEqual", equalTo(String.valueOf(start.toEpochMilli())))
                )
        );
    }

    private void stubPage(MappingBuilder request, String nextToken, String... ids) {
        var quoted = Stream.of(ids).map(id -> "\"" + id + "\"").collect(Collectors.joining(","));
        server.stubFor(request.willReturn(okJson("{\"findingIds\":[" + quoted + "],\"nextToken\":\"" + nextToken + "\"}")));
    }

    private void stubGet(String firstId, Finding... findings) {
        server.stubFor(
            post(urlPathEqualTo(FINDINGS + "/get")).withRequestBody(matchingJsonPath("$.findingIds[0]", equalTo(firstId)))
                .willReturn(okJson("{\"findings\":[" + bodies(findings) + "]}"))
        );
    }

    private static String bodies(Finding... findings) {
        return Stream.of(findings)
            .map(finding -> "{\"id\":\"%s\",\"updatedAt\":\"%s\",\"severity\":9.1}".formatted(finding.id(), finding.updatedAt()))
            .collect(Collectors.joining(","));
    }

    private void stub(Finding... findings) {
        stubPage(post(urlPathEqualTo(FINDINGS)), "", Stream.of(findings).map(Finding::id).toArray(String[]::new));
        server.stubFor(post(urlPathEqualTo(FINDINGS + "/get")).willReturn(okJson("{\"findings\":[" + bodies(findings) + "]}")));
    }
}
