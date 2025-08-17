package com.example.testlib.servers;

import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static com.github.tomakehurst.wiremock.client.WireMock.*;

public class InMemoryWireMockServer {
    
    private static final Logger logger = LoggerFactory.getLogger(InMemoryWireMockServer.class);
    
    private final int port;
    private WireMockServer wireMockServer;
    
    public InMemoryWireMockServer(int port) {
        this.port = port;
    }
    
    public void start() {
        wireMockServer = new WireMockServer(WireMockConfiguration.options().port(port));
        wireMockServer.start();
        logger.info("WireMock server started on port {}", port);
    }
    
    public void stop() {
        if (wireMockServer != null) {
            wireMockServer.stop();
        }
        logger.info("WireMock server stopped");
    }
    
    public void stubFor(String url, String method, String responseBody, int status) {
        switch (method.toUpperCase()) {
            case "GET":
                wireMockServer.stubFor(get(urlEqualTo(url))
                    .willReturn(aResponse()
                        .withStatus(status)
                        .withHeader("Content-Type", "application/json")
                        .withBody(responseBody)));
                break;
            case "POST":
                wireMockServer.stubFor(post(urlEqualTo(url))
                    .willReturn(aResponse()
                        .withStatus(status)
                        .withHeader("Content-Type", "application/json")
                        .withBody(responseBody)));
                break;
            case "PUT":
                wireMockServer.stubFor(put(urlEqualTo(url))
                    .willReturn(aResponse()
                        .withStatus(status)
                        .withHeader("Content-Type", "application/json")
                        .withBody(responseBody)));
                break;
            case "DELETE":
                wireMockServer.stubFor(delete(urlEqualTo(url))
                    .willReturn(aResponse()
                        .withStatus(status)));
                break;
        }
        logger.info("Stubbed {} {} -> {}", method, url, status);
    }
    
    public void reset() {
        if (wireMockServer != null) {
            wireMockServer.resetAll();
        }
    }
    
    public WireMockServer getWireMockServer() {
        return wireMockServer;
    }
}
