package io.github.sullis.testcontainers.playground;

import eu.rekawek.toxiproxy.Proxy;
import eu.rekawek.toxiproxy.ToxiproxyClient;
import eu.rekawek.toxiproxy.model.Toxic;
import eu.rekawek.toxiproxy.model.ToxicDirection;
import java.net.URI;
import java.time.Duration;
import java.util.concurrent.ExecutionException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.toxiproxy.ToxiproxyContainer;
import org.testcontainers.utility.DockerImageName;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.http.nio.netty.NettyNioAsyncHttpClient;
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.dynamodb.model.ListTablesResponse;

import static io.github.sullis.testcontainers.playground.AwsTestSupport.assertSuccess;
import static io.github.sullis.testcontainers.playground.AwsTestSupport.configure;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;


public class ToxiproxyTest {

  private static final int DYNAMODB_PORT = 8000;
  private static final int PROXIED_PORT = 8666;
  private static final String DYNAMODB_ALIAS = "dynamodb";

  private static final Network NETWORK = Network.newNetwork();

  private static final GenericContainer<?> DYNAMODB = new GenericContainer<>(DockerImageName.parse("amazon/dynamodb-local:3.3.1"))
      .withExposedPorts(DYNAMODB_PORT)
      .withNetwork(NETWORK)
      .withNetworkAliases(DYNAMODB_ALIAS);

  private static final ToxiproxyContainer TOXIPROXY = new ToxiproxyContainer(DockerImageName.parse("ghcr.io/shopify/toxiproxy:2.13.0"))
      .withNetwork(NETWORK);

  private static ToxiproxyClient toxiproxyClient;
  private static Proxy dynamoDbProxy;

  @BeforeAll
  public static void startContainers() throws Exception {
    DYNAMODB.start();
    TOXIPROXY.start();
    toxiproxyClient = new ToxiproxyClient(TOXIPROXY.getHost(), TOXIPROXY.getControlPort());
    dynamoDbProxy = toxiproxyClient.createProxy(
        "dynamodb",
        "0.0.0.0:" + PROXIED_PORT,
        DYNAMODB_ALIAS + ":" + DYNAMODB_PORT);
  }

  @AfterEach
  public void resetToxics() throws Exception {
    if (dynamoDbProxy != null) {
      for (Toxic toxic : dynamoDbProxy.toxics().getAll()) {
        toxic.remove();
      }
      if (!dynamoDbProxy.isEnabled()) {
        dynamoDbProxy.enable();
      }
    }
  }

  @AfterAll
  public static void stopContainers() {
    if (TOXIPROXY != null) {
      TOXIPROXY.stop();
    }
    if (DYNAMODB != null) {
      DYNAMODB.stop();
    }
    NETWORK.close();
  }

  @Test
  public void version() throws Exception {
    assertThat(toxiproxyClient.version()).contains("2.13.0");
  }

  @Test
  public void latencyToxic() throws Exception {
    try (DynamoDbAsyncClient dbClient = createDynamoDbClient()) {
      ListTablesResponse baselineResponse = dbClient.listTables().get();
      assertSuccess(baselineResponse);

      long latencyMs = 500L;
      dynamoDbProxy.toxics().latency("latency-downstream", ToxicDirection.DOWNSTREAM, latencyMs);

      long startNanos = System.nanoTime();
      ListTablesResponse delayedResponse = dbClient.listTables().get();
      long elapsedMs = Duration.ofNanos(System.nanoTime() - startNanos).toMillis();

      assertSuccess(delayedResponse);
      assertThat(elapsedMs).isGreaterThanOrEqualTo(latencyMs);
    }
  }

  @Test
  public void disableAndReenableProxy() throws Exception {
    try (DynamoDbAsyncClient dbClient = createDynamoDbClient()) {
      assertSuccess(dbClient.listTables().get());

      dynamoDbProxy.disable();
      assertThatThrownBy(() -> dbClient.listTables().get())
          .isInstanceOf(ExecutionException.class);

      dynamoDbProxy.enable();
      assertSuccess(dbClient.listTables().get());
    }
  }

  private static DynamoDbAsyncClient createDynamoDbClient() {
    return configure(
        DynamoDbAsyncClient.builder()
            .httpClient(NettyNioAsyncHttpClient.builder().build())
            .overrideConfiguration(ClientOverrideConfiguration.builder()
                .apiCallAttemptTimeout(Duration.ofSeconds(3))
                .apiCallTimeout(Duration.ofSeconds(5))
                .build()),
        proxyEndpoint())
        .build();
  }

  private static URI proxyEndpoint() {
    return URI.create("http://" + TOXIPROXY.getHost() + ":" + TOXIPROXY.getMappedPort(PROXIED_PORT));
  }

}
