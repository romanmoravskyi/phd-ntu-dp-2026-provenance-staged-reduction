package org.romanmoravskyi.phd.usecases.storageprovenance.function;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;

/**
 * Small OpenSearch admin REST client used by {@link StorageLifecycleCoordinator}.
 *
 * <p>It uses one {@link HttpClient} with short connect and request timeouts, and Jackson for JSON.
 * <b>No method throws.</b> The coordinator only adjusts storage settings and the results do not depend
 * on it, so the job must survive OpenSearch being slow or unavailable. A failed call returns
 * {@code null} or {@code false}, and the coordinator counts it in {@code actionFailures} and goes on.
 *
 * <p>Operations:
 * <ol>
 *   <li>{@link #rollover(String)}: {@code POST /<alias>/_rollover} without conditions. Returns the
 *       closed {@code old_index} from the response.</li>
 *   <li>{@link #forceMerge(String, int)}: {@code POST /<index>/_forcemerge?max_num_segments=N}. This step
 *       can be slow. A client-side timeout means "issued, the merge continues on the server" and
 *       returns {@code true}, so a long merge is not reported as an error.</li>
 *   <li>{@link #resolveWriteIndex(String)}: {@code GET /_alias/<alias>}, finds the current write index.</li>
 *   <li>{@link #putRefreshInterval(String, String)}: {@code PUT /<index>/_settings
 *       {"index.refresh_interval":"..."}}.</li>
 * </ol>
 *
 * <p>The base URL is {@code http://<host>:<port>} from {@code sink.opensearch.hostname} and
 * {@code sink.opensearch.port}.
 */
public class OpenSearchAdminClient {

    private static final Logger LOG = LoggerFactory.getLogger(OpenSearchAdminClient.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final String baseUrl;              // http://host:port
    private final Duration requestTimeout;
    private final HttpClient http;

    public OpenSearchAdminClient(String host, int port, Duration timeout) {
        this.baseUrl = "http://" + host + ":" + port;
        this.requestTimeout = timeout;
        this.http = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(timeout)
                .build();
    }

    /**
     * Roll over a write alias without conditions.
     *
     * @return the name of the closed physical index ({@code old_index}), or {@code null} on any failure
     *         (non-2xx, timeout, connection error, missing field). The caller then skips the next steps.
     */
    public String rollover(String alias) {
        try {
            HttpResponse<String> response = send("POST", "/" + alias + "/_rollover", "{}");
            if (response == null || response.statusCode() / 100 != 2) {
                LOG.warn("rollover of alias '{}' -> HTTP {}", alias,
                        response == null ? "n/a" : response.statusCode());
                return null;
            }
            JsonNode body = MAPPER.readTree(response.body());
            String oldIndex = body.path("old_index").asText(null);
            if (oldIndex == null || oldIndex.isEmpty()) {
                LOG.warn("rollover of alias '{}' returned no old_index (body: {})", alias, response.body());
                return null;
            }
            return oldIndex;
        } catch (Exception e) {
            LOG.warn("rollover of alias '{}' failed: {}", alias, e.toString());
            return null;
        }
    }

    /**
     * Force-merge an index down to {@code maxSegments} segments.
     *
     * @return {@code true} if the merge was issued and either completed 2xx or is still running server-side
     *         after a client-side timeout; {@code false} on a definite failure (non-2xx, connection error).
     */
    public boolean forceMerge(String index, int maxSegments) {
        try {
            HttpResponse<String> response = send("POST",
                    "/" + index + "/_forcemerge?max_num_segments=" + maxSegments, null);
            if (response == null || response.statusCode() / 100 != 2) {
                LOG.warn("forcemerge of '{}' -> HTTP {}", index,
                        response == null ? "n/a" : response.statusCode());
                return false;
            }
            return true;
        } catch (HttpTimeoutException te) {
            // A force-merge can outlast the short request timeout; the merge proceeds server-side. Treat it
            // as issued so it is not mislabelled a failure, and keep the coordinator responsive.
            LOG.info("forcemerge of '{}' not confirmed within {} ms (continues server-side)",
                    index, requestTimeout.toMillis());
            return true;
        } catch (Exception e) {
            LOG.warn("forcemerge of '{}' failed: {}", index, e.toString());
            return false;
        }
    }

    /**
     * Find the physical index that a write alias points at now ({@code is_write_index=true}).
     *
     * <p>{@code PUT /<alias>/_settings} changes every index behind the alias, also the closed ones. The
     * coordinator must change only the write index, so it needs its name.
     *
     * @return the write index name, or {@code null} on any failure or if no member has
     *         {@code is_write_index=true}.
     */
    public String resolveWriteIndex(String alias) {
        try {
            HttpResponse<String> response = send("GET", "/_alias/" + alias, null);
            if (response == null || response.statusCode() / 100 != 2) {
                LOG.warn("resolve write index of alias '{}' -> HTTP {}", alias,
                        response == null ? "n/a" : response.statusCode());
                return null;
            }
            JsonNode body = MAPPER.readTree(response.body());
            var indexNames = body.fieldNames();
            while (indexNames.hasNext()) {
                String indexName = indexNames.next();
                if (body.path(indexName).path("aliases").path(alias).path("is_write_index").asBoolean(false)) {
                    return indexName;
                }
            }
            LOG.warn("alias '{}' has no member with is_write_index=true (body: {})", alias, response.body());
            return null;
        } catch (Exception e) {
            LOG.warn("resolve write index of alias '{}' failed: {}", alias, e.toString());
            return null;
        }
    }

    /**
     * Set {@code index.refresh_interval} on an index (or a write alias).
     *
     * @return {@code true} on a 2xx response, {@code false} on any failure.
     */
    public boolean putRefreshInterval(String index, String value) {
        try {
            String body = "{\"index.refresh_interval\":\"" + value + "\"}";
            HttpResponse<String> response = send("PUT", "/" + index + "/_settings", body);
            if (response == null || response.statusCode() / 100 != 2) {
                LOG.warn("set refresh_interval={} on '{}' -> HTTP {}", value, index,
                        response == null ? "n/a" : response.statusCode());
                return false;
            }
            return true;
        } catch (Exception e) {
            LOG.warn("set refresh_interval={} on '{}' failed: {}", value, index, e.toString());
            return false;
        }
    }

    private HttpResponse<String> send(String method, String path, String jsonBody) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + path))
                .timeout(requestTimeout)
                .header("Accept", "application/json");
        if (jsonBody != null) {
            builder.header("Content-Type", "application/json")
                    .method(method, HttpRequest.BodyPublishers.ofString(jsonBody, StandardCharsets.UTF_8));
        } else {
            builder.method(method, HttpRequest.BodyPublishers.noBody());
        }
        return http.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }
}
