package io.kestra.plugin.aws.resource;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

import org.slf4j.Logger;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.plugin.cloudproviders.shared.CloudResource;

import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.services.rds.RdsClient;
import software.amazon.awssdk.services.redshift.RedshiftClient;
import software.amazon.awssdk.utils.SdkAutoCloseable;

// Adds the endpoint, port and database name Resource Explorer omits. Each region is listed once per type, then joined by ARN.
final class DatabaseEndpoints implements AutoCloseable {
    private static final String RDS_INSTANCE = "rds:db";
    private static final String RDS_CLUSTER = "rds:cluster";
    private static final String REDSHIFT_CLUSTER = "redshift:cluster";

    @FunctionalInterface
    interface ClientFactory<C extends SdkAutoCloseable> {
        C create(String region) throws IllegalVariableEvaluationException;
    }

    private final Logger logger;
    private final ClientFactory<RdsClient> rdsFactory;
    private final ClientFactory<RedshiftClient> redshiftFactory;
    private final Map<String, RdsClient> rdsClients = new HashMap<>();
    private final Map<String, RedshiftClient> redshiftClients = new HashMap<>();
    private final Map<String, Map<String, Map<String, Object>>> endpointsByArn = new HashMap<>();

    DatabaseEndpoints(Logger logger, ClientFactory<RdsClient> rdsFactory, ClientFactory<RedshiftClient> redshiftFactory) {
        this.logger = logger;
        this.rdsFactory = rdsFactory;
        this.redshiftFactory = redshiftFactory;
    }

    CloudResource enrich(CloudResource resource) {
        var type = resource.getType();
        var region = resource.getRegion();
        if (region == null || !(RDS_INSTANCE.equals(type) || RDS_CLUSTER.equals(type) || REDSHIFT_CLUSTER.equals(type))) {
            return resource;
        }

        var endpoints = endpointsByArn.computeIfAbsent("%s|%s".formatted(type, region), key -> load(type, region)).get(resource.getId());
        if (endpoints == null) {
            return resource;
        }

        var properties = new LinkedHashMap<>(resource.getProperties());
        properties.putAll(endpoints);
        return resource.toBuilder().properties(properties).build();
    }

    private Map<String, Map<String, Object>> load(String type, String region) {
        try {
            return switch (type) {
                case RDS_INSTANCE -> rdsInstances(rdsClient(region));
                case RDS_CLUSTER -> rdsClusters(rdsClient(region));
                default -> redshiftClusters(redshiftClient(region));
            };
        } catch (SdkException | IllegalVariableEvaluationException e) {
            logger.warn("Could not add endpoints to the {} resources of region '{}', they are kept without them: {}", type, region, e.getMessage());
            return Map.of();
        }
    }

    private Map<String, Map<String, Object>> rdsInstances(RdsClient client) {
        var result = new HashMap<String, Map<String, Object>>();
        for (var instance : client.describeDBInstancesPaginator().dbInstances()) {
            var endpoint = instance.endpoint();
            result.put(instance.dbInstanceArn(), endpoint(endpoint == null ? null : endpoint.address(), endpoint == null ? null : endpoint.port(), instance.dbName()));
        }
        return result;
    }

    private Map<String, Map<String, Object>> rdsClusters(RdsClient client) {
        var result = new HashMap<String, Map<String, Object>>();
        for (var cluster : client.describeDBClustersPaginator().dbClusters()) {
            result.put(cluster.dbClusterArn(), endpoint(cluster.endpoint(), cluster.port(), cluster.databaseName()));
        }
        return result;
    }

    private Map<String, Map<String, Object>> redshiftClusters(RedshiftClient client) {
        var result = new HashMap<String, Map<String, Object>>();
        for (var cluster : client.describeClustersPaginator().clusters()) {
            var arn = clusterArn(cluster.clusterNamespaceArn(), cluster.clusterIdentifier());
            if (arn != null) {
                var endpoint = cluster.endpoint();
                result.put(arn, endpoint(endpoint == null ? null : endpoint.address(), endpoint == null ? null : endpoint.port(), cluster.dbName()));
            }
        }
        return result;
    }

    // DescribeClusters has no cluster ARN, so it is built from the namespace ARN, which has the same partition, region and account.
    private static String clusterArn(String namespaceArn, String identifier) {
        if (namespaceArn == null || identifier == null) {
            return null;
        }
        var parts = namespaceArn.split(":");
        return parts.length < 5 ? null : "%s:%s:%s:%s:%s:cluster:%s".formatted(parts[0], parts[1], parts[2], parts[3], parts[4], identifier);
    }

    private static Map<String, Object> endpoint(String address, Integer port, String database) {
        var endpoint = new LinkedHashMap<String, Object>();
        if (address != null) {
            endpoint.put("endpointAddress", address);
        }
        if (port != null) {
            endpoint.put("endpointPort", port);
        }
        if (database != null) {
            endpoint.put("databaseName", database);
        }
        return endpoint;
    }

    private RdsClient rdsClient(String region) throws IllegalVariableEvaluationException {
        var client = rdsClients.get(region);
        if (client == null) {
            client = rdsFactory.create(region);
            rdsClients.put(region, client);
        }
        return client;
    }

    private RedshiftClient redshiftClient(String region) throws IllegalVariableEvaluationException {
        var client = redshiftClients.get(region);
        if (client == null) {
            client = redshiftFactory.create(region);
            redshiftClients.put(region, client);
        }
        return client;
    }

    @Override
    public void close() {
        rdsClients.values().forEach(SdkAutoCloseable::close);
        redshiftClients.values().forEach(SdkAutoCloseable::close);
    }
}
