package io.kestra.plugin.aws.guardduty;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.github.tomakehurst.wiremock.WireMockServer;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.common.FetchType;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.serializers.FileSerde;
import io.kestra.core.utils.IdUtils;
import io.kestra.plugin.aws.shared.AbstractConnection;

import jakarta.inject.Inject;

import static com.github.tomakehurst.wiremock.client.WireMock.*;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.options;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Runs the tasks with the real GuardDuty client against WireMock, so the requests and the pagination are exercised. */
@KestraTest
class GuardDutyTasksTest {
    private static final String FINDINGS = "/detector/d-1/findings";

    @Inject
    RunContextFactory runContextFactory;

    private WireMockServer server;

    @BeforeEach
    void start() {
        server = new WireMockServer(options().dynamicPort());
        server.start();
        server.stubFor(get(urlPathEqualTo("/detector")).willReturn(okJson("{\"detectorIds\":[\"d-1\"],\"nextToken\":\"\"}")));
    }

    @AfterEach
    void stop() {
        server.stop();
    }

    @Test
    void givenTwoPages_whenListDetectors_thenReturnsAll() throws Exception {
        server.stubFor(get(urlPathEqualTo("/detector")).willReturn(okJson("{\"detectorIds\":[\"d-1\"],\"nextToken\":\"t\"}")));
        server.stubFor(get(urlPathEqualTo("/detector")).withQueryParam("nextToken", equalTo("t")).willReturn(okJson("{\"detectorIds\":[\"d-2\"]}")));

        var output = connect(ListDetectors.builder(), ListDetectors.class).build().run(runContextFactory.of());

        assertThat(output.getDetectorIds(), contains("d-1", "d-2"));
        assertThat(output.getCount(), is(2));
    }

    @Test
    void givenDefaults_whenList_thenStoresActiveFindingsOfTheResolvedDetector() throws Exception {
        stubList("", "f-1", "f-2");
        // GuardDuty does not keep the order of the requested IDs
        stubGet(finding("f-2"), finding("f-1"));
        var runContext = runContextFactory.of();

        var output = connect(io.kestra.plugin.aws.guardduty.List.builder(), io.kestra.plugin.aws.guardduty.List.class).build().run(runContext);

        assertThat(output.getIds(), contains("f-1", "f-2"));
        assertThat(output.getCount(), is(2));
        assertThat(output.getTruncated(), is(false));
        assertThat(output.getFindings(), nullValue());
        try (var reader = new BufferedReader(new InputStreamReader(runContext.storage().getFile(output.getUri())))) {
            var stored = FileSerde.readAll(reader, Map.class).collectList().block();
            assertThat(stored.stream().map(finding -> finding.get("id")).toList(), contains("f-1", "f-2"));
        }
        server.verify(
            postRequestedFor(urlPathEqualTo(FINDINGS))
                .withRequestBody(matchingJsonPath("$.findingCriteria.criterion['service.archived'].equals[0]", equalTo("false")))
                .withRequestBody(matchingJsonPath("$.sortCriteria.attributeName", equalTo("updatedAt")))
                .withRequestBody(matchingJsonPath("$.sortCriteria.orderBy", equalTo("DESC")))
        );
    }

    @Test
    void givenFetch_whenList_thenReturnsNestedFindingWithApiFieldNames() throws Exception {
        stubList("", "f-1");
        stubGet(finding("f-1"));

        var output = list().fetchType(Property.ofValue(FetchType.FETCH)).build().run(runContextFactory.of());

        var finding = output.getFindings().getFirst();
        assertThat(finding.get("severity"), is(8.5));
        assertThat(finding.get("updatedAt"), is("2026-10-20T12:00:00.000Z"));
        assertThat(((Map<?, ?>) finding.get("resource")).get("resourceType"), is("Instance"));
        assertThat(((Map<?, ?>) finding.get("service")).get("archived"), is(false));
        // not returned by AWS, so not present rather than null or empty
        assertThat(finding.containsKey("confidence"), is(false));
        assertThat(((Map<?, ?>) finding.get("service")).containsKey("threatIntelligenceDetails"), is(false));
    }

    @Test
    void givenCriteriaAndMinSeverity_whenList_thenSendsConditions() throws Exception {
        stubList("");

        list()
            .detectorId(Property.ofValue("d-1"))
            .criteria(
                Property.ofValue(
                    Map.of("type", Map.of("eq", List.of("a", "b")), "region", Map.of("neq", "eu-west-1"), "updatedAt", Map.of("gte", "1486685375000"))
                )
            )
            .minSeverity(Property.ofValue(9))
            .includeArchived(Property.ofValue(true))
            .build().run(runContextFactory.of());

        server.verify(
            postRequestedFor(urlPathEqualTo(FINDINGS))
                .withRequestBody(matchingJsonPath("$.findingCriteria.criterion.type.equals[1]", equalTo("b")))
                .withRequestBody(matchingJsonPath("$.findingCriteria.criterion.region.notEquals[0]", equalTo("eu-west-1")))
                .withRequestBody(matchingJsonPath("$.findingCriteria.criterion.updatedAt.greaterThanOrEqual", equalTo("1486685375000")))
                .withRequestBody(matchingJsonPath("$.findingCriteria.criterion.severity.greaterThanOrEqual", equalTo("9")))
                .withRequestBody(notContaining("service.archived"))
        );
        server.verify(0, getRequestedFor(urlPathEqualTo("/detector")));
    }

    @Test
    void givenMoreThanMaxResults_whenList_thenPaginatesAndTruncates() throws Exception {
        stubList("page-2", ids(0, 50));
        server.stubFor(
            post(urlPathEqualTo(FINDINGS)).withRequestBody(matchingJsonPath("$.nextToken", equalTo("page-2")))
                .willReturn(okJson(idsPage("page-3", ids(50, 100))))
        );

        var output = list().hydrate(Property.ofValue(false)).maxResults(Property.ofValue(60)).build().run(runContextFactory.of());

        assertThat(output.getIds(), hasSize(60));
        assertThat(output.getTruncated(), is(true));
        assertThat(output.getUri(), nullValue());
        server.verify(2, postRequestedFor(urlPathEqualTo(FINDINGS)));
        server.verify(0, postRequestedFor(urlPathEqualTo(FINDINGS + "/get")));
    }

    @Test
    void givenFetchOne_whenList_thenRequestsOnlyOneFinding() throws Exception {
        stubList("more", "f-1");
        stubGet(finding("f-1"));

        var output = list().fetchType(Property.ofValue(FetchType.FETCH_ONE)).build().run(runContextFactory.of());

        assertThat(output.getFinding().get("id"), is("f-1"));
        server.verify(1, postRequestedFor(urlPathEqualTo(FINDINGS)).withRequestBody(matchingJsonPath("$.maxResults", equalTo("1"))));
    }

    @Test
    void givenInvalidFilters_whenList_thenFailsWithClearMessage() {
        assertThat(listError(list().minSeverity(Property.ofValue(11))), containsString("between 0 and 10"));
        assertThat(listError(list().maxResults(Property.ofValue(0))), containsString("maxResults"));
        assertThat(listError(list().criteria(criteria("type", Map.of("like", "x")))), containsString("Unknown operator `like`"));
        // GuardDuty only supports it in saved filters
        assertThat(listError(list().criteria(criteria("type", Map.of("matches", "x")))), containsString("Unknown operator `matches`"));
        assertThat(listError(list().criteria(criteria("severity", Map.of("gte", 7.5)))), containsString("whole number"));
        assertThat(listError(list().criteria(criteria("type", "x"))), containsString("map of operators"));
        assertThat(listError(list().criteria(criteria("severity", Map.of("gte", 7))).minSeverity(Property.ofValue(7))), containsString("not both"));
    }

    @Test
    void givenNoDetector_whenList_thenFailsWithClearMessage() {
        server.stubFor(get(urlPathEqualTo("/detector")).willReturn(okJson("{\"detectorIds\":[]}")));

        var error = assertThrows(IllegalStateException.class, () -> list().build().run(runContextFactory.of()));

        assertThat(error.getMessage(), containsString("No GuardDuty detector"));
    }

    @Test
    void givenUnknownId_whenGet_thenReturnsTheOthersInOrder() throws Exception {
        stubGet(finding("f-2"), finding("f-1"));

        var output = connect(Get.builder(), Get.class).findingIds(Property.ofValue(List.of("f-1", "missing", "f-2", "f-1"))).build()
            .run(runContextFactory.of());

        assertThat(output.getFindings().stream().map(finding -> finding.get("id")).toList(), contains("f-1", "f-2"));
        assertThat(output.getCount(), is(2));
    }

    @Test
    void givenMoreThan50Ids_whenGet_thenReadsInBatches() throws Exception {
        stubGet(finding("f-0"));
        server.stubFor(
            post(urlPathEqualTo(FINDINGS + "/get")).withRequestBody(equalToJson("{\"findingIds\":[\"f-50\"]}"))
                .willReturn(okJson("{\"findings\":[" + finding("f-50") + "]}"))
        );

        var output = connect(Get.builder(), Get.class).findingIds(Property.ofValue(List.of(ids(0, 51)))).build().run(runContextFactory.of());

        assertThat(output.getFindings().stream().map(finding -> finding.get("id")).toList(), contains("f-0", "f-50"));
        server.verify(2, postRequestedFor(urlPathEqualTo(FINDINGS + "/get")));
    }

    @Test
    void givenFetchNone_whenList_thenReturnsOnlyIds() throws Exception {
        stubList("", "f-1");

        var output = list().fetchType(Property.ofValue(FetchType.NONE)).build().run(runContextFactory.of());

        assertThat(output.getIds(), contains("f-1"));
        assertThat(output.getUri(), nullValue());
        server.verify(0, postRequestedFor(urlPathEqualTo(FINDINGS + "/get")));
    }

    @Test
    void givenMoreThan50Ids_whenArchive_thenSendsBatches() throws Exception {
        server.stubFor(post(urlPathEqualTo(FINDINGS + "/archive")).willReturn(okJson("{}")));

        var output = connect(Archive.builder(), Archive.class).findingIds(Property.ofValue(List.of(ids(0, 51)))).build().run(runContextFactory.of());

        assertThat(output.getCount(), is(51));
        server.verify(2, postRequestedFor(urlPathEqualTo(FINDINGS + "/archive")));
        server.verify(1, postRequestedFor(urlPathEqualTo(FINDINGS + "/archive")).withRequestBody(equalToJson("{\"findingIds\":[\"f-50\"]}")));
    }

    @Test
    void givenUnarchive_whenArchive_thenCallsUnarchive() throws Exception {
        server.stubFor(post(urlPathEqualTo(FINDINGS + "/unarchive")).willReturn(okJson("{}")));

        connect(Archive.builder(), Archive.class)
            .findingIds(Property.ofValue(List.of("f-1")))
            .action(Property.ofValue(Archive.Action.UNARCHIVE))
            .build().run(runContextFactory.of());

        server.verify(1, postRequestedFor(urlPathEqualTo(FINDINGS + "/unarchive")).withRequestBody(equalToJson("{\"findingIds\":[\"f-1\"]}")));
    }

    @Test
    void givenNoIds_whenArchive_thenDoesNotCallAws() throws Exception {
        var output = connect(Archive.builder(), Archive.class).findingIds(Property.ofValue(List.of())).build().run(runContextFactory.of());

        assertThat(output.getCount(), is(0));
        assertThat(server.getAllServeEvents(), empty());
    }

    @Test
    void givenComment_whenUpdateFeedback_thenSendsRating() throws Exception {
        server.stubFor(post(urlPathEqualTo(FINDINGS + "/feedback")).willReturn(okJson("{}")));

        connect(UpdateFeedback.builder(), UpdateFeedback.class)
            .findingIds(Property.ofExpression("{{ [id] }}"))
            .feedback(Property.ofValue(UpdateFeedback.Feedback.NOT_USEFUL))
            .comment(Property.ofExpression("checked by {{ team }}"))
            .build().run(runContextFactory.of(Map.of("id", "f-1", "team", "SOC")));

        server.verify(
            postRequestedFor(urlPathEqualTo(FINDINGS + "/feedback"))
                .withRequestBody(equalToJson("{\"findingIds\":[\"f-1\"],\"feedback\":\"NOT_USEFUL\",\"comments\":\"checked by SOC\"}"))
        );
    }

    private io.kestra.plugin.aws.guardduty.List.ListBuilder<?, ?> list() {
        return connect(io.kestra.plugin.aws.guardduty.List.builder(), io.kestra.plugin.aws.guardduty.List.class);
    }

    private <B extends AbstractConnection.AbstractConnectionBuilder<?, ?>> B connect(B builder, Class<?> type) {
        builder.id(IdUtils.create())
            .type(type.getName());
        builder.region(Property.ofValue("eu-west-1"))
            .accessKeyId(Property.ofValue("test"))
            .secretKeyId(Property.ofValue("test"))
            .endpointOverride(Property.ofValue(server.baseUrl()));
        return builder;
    }

    private String listError(io.kestra.plugin.aws.guardduty.List.ListBuilder<?, ?> builder) {
        return assertThrows(IllegalArgumentException.class, () -> builder.build().run(runContextFactory.of())).getMessage();
    }

    private static Property<Map<String, Object>> criteria(String field, Object operators) {
        return Property.ofValue(Map.of(field, operators));
    }

    private void stubList(String nextToken, String... ids) {
        server.stubFor(post(urlPathEqualTo(FINDINGS)).willReturn(okJson(idsPage(nextToken, ids))));
    }

    private void stubGet(String... findings) {
        server.stubFor(post(urlPathEqualTo(FINDINGS + "/get")).willReturn(okJson("{\"findings\":[" + String.join(",", findings) + "]}")));
    }

    private static String idsPage(String nextToken, String... ids) {
        var quoted = List.of(ids).stream().map(id -> "\"" + id + "\"").collect(Collectors.joining(","));
        return "{\"findingIds\":[" + quoted + "],\"nextToken\":\"" + nextToken + "\"}";
    }

    private static String[] ids(int from, int to) {
        return IntStream.range(from, to).mapToObj(index -> "f-" + index).toArray(String[]::new);
    }

    private static String finding(String id) {
        return """
            {"id":"%s","title":"Title","type":"Recon:EC2/PortProbeUnprotectedPort","severity":8.5,"updatedAt":"2026-10-20T12:00:00.000Z",
              "resource":{"resourceType":"Instance"},"service":{"archived":false,"count":3}}
            """.formatted(id);
    }
}
