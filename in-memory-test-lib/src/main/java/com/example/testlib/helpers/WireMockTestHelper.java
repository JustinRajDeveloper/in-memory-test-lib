// Fixed WireMockTestHelper.java
package com.example.testlib.helpers;

import com.example.testlib.servers.InMemoryWireMockServer;
import com.github.tomakehurst.wiremock.client.WireMock;
import com.github.tomakehurst.wiremock.matching.RequestPatternBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static com.github.tomakehurst.wiremock.client.WireMock.*;

public class WireMockTestHelper {

    private static final Logger logger = LoggerFactory.getLogger(WireMockTestHelper.class);
    private final InMemoryWireMockServer server;

    public WireMockTestHelper(InMemoryWireMockServer server) {
        this.server = server;
        // Configure WireMock to use our server instance
        WireMock.configureFor("localhost", 8080);
    }

    public void stubFor(String url, String method, String responseBody, int status) {
        server.stubFor(url, method, responseBody, status);
    }

    public void stubGet(String url, String responseBody) {
        stubFor(url, "GET", responseBody, 200);
    }

    public void stubPost(String url, String responseBody) {
        stubFor(url, "POST", responseBody, 200);
    }

    public void stubPut(String url, String responseBody) {
        stubFor(url, "PUT", responseBody, 200);
    }

    public void stubDelete(String url) {
        stubFor(url, "DELETE", "", 204);
    }

    public void verifyGet(String url) {
        // This will throw exception if verification fails - for strict testing
        server.getWireMockServer().verify(getRequestedFor(urlEqualTo(url)));
    }

    public void verifyPost(String url) {
        // This will throw exception if verification fails - for strict testing
        server.getWireMockServer().verify(postRequestedFor(urlEqualTo(url)));
    }

    public void verifyPut(String url) {
        server.getWireMockServer().verify(putRequestedFor(urlEqualTo(url)));
    }

    public void verifyDelete(String url) {
        server.getWireMockServer().verify(deleteRequestedFor(urlEqualTo(url)));
    }

    // Non-throwing verification methods
    public boolean wasGetCalled(String url) {
        try {
            int count = getRequestCount(url, "GET");
            logger.debug("GET {} was called {} times", url, count);
            return count > 0;
        } catch (Exception e) {
            logger.debug("Error checking GET {}: {}", url, e.getMessage());
            return false;
        }
    }

    public boolean wasPostCalled(String url) {
        try {
            int count = getRequestCount(url, "POST");
            logger.debug("POST {} was called {} times", url, count);
            return count > 0;
        } catch (Exception e) {
            logger.debug("Error checking POST {}: {}", url, e.getMessage());
            return false;
        }
    }

    public boolean wasPutCalled(String url) {
        try {
            int count = getRequestCount(url, "PUT");
            logger.debug("PUT {} was called {} times", url, count);
            return count > 0;
        } catch (Exception e) {
            logger.debug("Error checking PUT {}: {}", url, e.getMessage());
            return false;
        }
    }

    public boolean wasDeleteCalled(String url) {
        try {
            int count = getRequestCount(url, "DELETE");
            logger.debug("DELETE {} was called {} times", url, count);
            return count > 0;
        } catch (Exception e) {
            logger.debug("Error checking DELETE {}: {}", url, e.getMessage());
            return false;
        }
    }

    public int getRequestCount(String url, String method) {
        try {
            RequestPatternBuilder pattern;
            switch (method.toUpperCase()) {
                case "GET":
                    pattern = getRequestedFor(urlEqualTo(url));
                    break;
                case "POST":
                    pattern = postRequestedFor(urlEqualTo(url));
                    break;
                case "PUT":
                    pattern = putRequestedFor(urlEqualTo(url));
                    break;
                case "DELETE":
                    pattern = deleteRequestedFor(urlEqualTo(url));
                    break;
                default:
                    return 0;
            }

            return server.getWireMockServer().countRequestsMatching(pattern.build()).getCount();
        } catch (Exception e) {
            logger.warn("Error getting request count for {} {}: {}", method, url, e.getMessage());
            return 0;
        }
    }

    // Helper method to check if any requests were made at all
    public boolean hasAnyRequests() {
        try {
            return server.getWireMockServer().getAllServeEvents().size() > 0;
        } catch (Exception e) {
            logger.warn("Error checking for any requests: {}", e.getMessage());
            return false;
        }
    }

    // Helper method to list all received requests (for debugging)
    public void logAllRequests() {
        try {
            var events = server.getWireMockServer().getAllServeEvents();
            logger.info("Total requests received: {}", events.size());
            events.forEach(event -> {
                var request = event.getRequest();
                logger.info("Request: {} {} - Response: {}",
                        request.getMethod(),
                        request.getUrl(),
                        event.getResponse().getStatus());
            });
        } catch (Exception e) {
            logger.warn("Error logging requests: {}", e.getMessage());
        }
    }

    // Safe verification that doesn't throw but logs
    public void safeVerifyGet(String url) {
        if (!wasGetCalled(url)) {
            logger.warn("Expected GET request to {} was not received", url);
            logAllRequests();
        } else {
            logger.info("GET request to {} was successfully verified", url);
        }
    }

    public void safeVerifyPost(String url) {
        if (!wasPostCalled(url)) {
            logger.warn("Expected POST request to {} was not received", url);
            logAllRequests();
        } else {
            logger.info("POST request to {} was successfully verified", url);
        }
    }

    public void cleanAll() {
        server.reset();
        logger.info("Cleaned all WireMock stubs");
    }
}