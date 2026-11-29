package io.github.sullis.testcontainers.playground;

import com.github.dockerjava.api.DockerClient;
import java.util.HashMap;
import java.util.List;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.stream.Stream;
import javax.net.ssl.SSLHandshakeException;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.lifecycle.Startables;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.awscore.client.builder.AwsClientBuilder;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.http.SdkHttpConfigurationOption;
import software.amazon.awssdk.http.async.SdkAsyncHttpClient;
import software.amazon.awssdk.http.crt.AwsCrtAsyncHttpClient;
import software.amazon.awssdk.http.nio.netty.NettyNioAsyncHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeDefinition;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.CreateTableRequest;
import software.amazon.awssdk.services.dynamodb.model.CreateTableResponse;
import software.amazon.awssdk.services.dynamodb.model.DeleteTableRequest;
import software.amazon.awssdk.services.dynamodb.model.DeleteTableResponse;
import software.amazon.awssdk.services.dynamodb.model.DescribeTableRequest;
import software.amazon.awssdk.services.dynamodb.model.DescribeTableResponse;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.GetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.KeySchemaElement;
import software.amazon.awssdk.services.dynamodb.model.KeyType;
import software.amazon.awssdk.services.dynamodb.model.ProvisionedThroughput;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.PutItemResponse;
import software.amazon.awssdk.services.dynamodb.model.ScalarAttributeType;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.model.Bucket;
import software.amazon.awssdk.services.s3.model.CreateBucketResponse;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.ListBucketsResponse;
import software.amazon.awssdk.services.s3.model.NoSuchBucketException;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.utils.AttributeMap;

import static io.github.sullis.testcontainers.playground.AwsTestSupport.assertSuccess;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.params.provider.Arguments.arguments;


public class AwsEmulatorTest {

  private static final AwsEmulatorContainer AWS_EMULATOR = new AwsEmulatorContainer();

  private static final AttributeMap CRT_TRUST_ALL_OPTIONS = AttributeMap.builder()
      .put(SdkHttpConfigurationOption.TRUST_ALL_CERTIFICATES, Boolean.TRUE)
      .build();

  @BeforeAll
  public static void startAwsEmulator() {
    AWS_EMULATOR.start();
    assertThat(AWS_EMULATOR.getAccessKey()).startsWith("EMULATOR");
    assertThat(AWS_EMULATOR.getSecretKey()).isNotBlank();
    assertThat(AWS_EMULATOR.getCaCertificatePem()).isNotEmpty();
    assertThat(AWS_EMULATOR.getTrustStorePkcs12()).isNotEmpty();
  }

  @AfterAll
  public static void stopAwsEmulator() {
    AWS_EMULATOR.stop();
  }

  static Stream<Arguments> asyncHttpClients() {
    return Stream.of(
        arguments(
            "nettyAsyncHttpClient",
            (Supplier<SdkAsyncHttpClient>) () -> nettyClientFor(AWS_EMULATOR)
        ),
        arguments(
            "crtAsyncHttpClient",
            (Supplier<SdkAsyncHttpClient>) () -> AwsCrtAsyncHttpClient.builder()
                .buildWithDefaults(CRT_TRUST_ALL_OPTIONS)
        )
    );
  }

  @ParameterizedTest
  @MethodSource("asyncHttpClients")
  public void s3(final String sdkHttpClientName, final Supplier<SdkAsyncHttpClient> httpClientFactory) throws Throwable {
    try (SdkAsyncHttpClient sdkHttpClient = httpClientFactory.get();
         S3AsyncClient s3Client = createS3Client(sdkHttpClient)) {
      assertS3CreatePutGet(s3Client);
    }
  }

  @Test
  public void s3CrtClient() throws Throwable {
    try (S3AsyncClient s3Client = S3AsyncClient.crtBuilder()
        .endpointOverride(AWS_EMULATOR.getEndpoint())
        .credentialsProvider(credentialsProvider())
        .region(Region.of(AWS_EMULATOR.getRegion()))
        .forcePathStyle(true)
        .httpConfiguration(http -> http.trustAllCertificatesEnabled(true))
        .build()) {
      assertS3CreatePutGet(s3Client);
    }
  }

  @ParameterizedTest
  @MethodSource("asyncHttpClients")
  public void dynamoDb(final String sdkHttpClientName, final Supplier<SdkAsyncHttpClient> httpClientFactory)
      throws Throwable {
    final String key = "key-" + UUID.randomUUID();
    final String keyVal = "keyVal-" + UUID.randomUUID();
    final String tableName = "table-" + UUID.randomUUID();

    try (SdkAsyncHttpClient sdkHttpClient = httpClientFactory.get();
         DynamoDbAsyncClient dbClient = createDynamoDbClient(sdkHttpClient)) {
      CreateTableResponse createResponse = dbClient.createTable(CreateTableRequest.builder()
          .attributeDefinitions(AttributeDefinition.builder()
              .attributeName(key)
              .attributeType(ScalarAttributeType.S)
              .build())
          .keySchema(KeySchemaElement.builder()
              .attributeName(key)
              .keyType(KeyType.HASH)
              .build())
          .provisionedThroughput(ProvisionedThroughput.builder()
              .readCapacityUnits(10L)
              .writeCapacityUnits(10L)
              .build())
          .tableName(tableName)
          .build()).get();
      assertThat(createResponse.tableDescription().tableName()).isEqualTo(tableName);

      DescribeTableResponse describeResponse = dbClient.waiter()
          .waitUntilTableExists(DescribeTableRequest.builder().tableName(tableName).build())
          .get()
          .matched()
          .response()
          .orElseThrow();
      assertSuccess(describeResponse);
      assertThat(describeResponse.table().tableName()).isEqualTo(tableName);

      HashMap<String, AttributeValue> putItemValues = new HashMap<>();
      putItemValues.put(key, AttributeValue.builder().s(keyVal).build());
      putItemValues.put("city", AttributeValue.builder().s("Seattle").build());
      PutItemResponse putItemResponse = dbClient.putItem(PutItemRequest.builder()
          .tableName(tableName)
          .item(putItemValues)
          .build()).get();
      assertSuccess(putItemResponse);

      HashMap<String, AttributeValue> getItemKey = new HashMap<>();
      getItemKey.put(key, AttributeValue.builder().s(keyVal).build());
      GetItemResponse getItemResponse = dbClient.getItem(GetItemRequest.builder()
          .tableName(tableName)
          .key(getItemKey)
          .consistentRead(true)
          .build()).get();
      assertSuccess(getItemResponse);
      assertThat(getItemResponse.item().keySet()).containsExactlyInAnyOrder("city", key);

      DeleteTableResponse deleteTableResponse = dbClient.deleteTable(DeleteTableRequest.builder()
          .tableName(tableName)
          .build()).get();
      assertSuccess(deleteTableResponse);
    }
  }

  @Test
  public void twoConcurrentInstances() throws Throwable {
    try (AwsEmulatorContainer first = new AwsEmulatorContainer();
         AwsEmulatorContainer second = new AwsEmulatorContainer()) {
      Startables.deepStart(first, second).join();

      assertThat(first.getContainerId()).isNotEqualTo(second.getContainerId());
      assertThat(first.getEndpoint()).isNotEqualTo(second.getEndpoint());
      assertThat(first.getAccessKey()).isNotEqualTo(second.getAccessKey());
      assertThat(first.getSecretKey()).isNotEqualTo(second.getSecretKey());
      assertThat(first.getCaCertificatePem()).isNotEqualTo(second.getCaCertificatePem());
      assertThat(first.getTrustStorePkcs12()).isNotEqualTo(second.getTrustStorePkcs12());

      final String sharedBucket = "shared-bucket-" + UUID.randomUUID();
      final String sharedKey = "shared-key-" + UUID.randomUUID();
      final String firstPayload = "first-payload-" + UUID.randomUUID();
      final String secondPayload = "second-payload-" + UUID.randomUUID();
      final String firstOnlyBucket = "first-only-" + UUID.randomUUID();

      try (SdkAsyncHttpClient firstHttp = nettyClientFor(first);
           SdkAsyncHttpClient secondHttp = nettyClientFor(second);
           S3AsyncClient firstS3 = createS3Client(firstHttp, first);
           S3AsyncClient secondS3 = createS3Client(secondHttp, second);
           S3AsyncClient secondWithFirstTls = S3AsyncClient.builder()
               .httpClient(firstHttp)
               .endpointOverride(second.getEndpoint())
               .credentialsProvider(credentialsProvider(second))
               .region(Region.of(second.getRegion()))
               .forcePathStyle(true)
               .overrideConfiguration(cfg -> cfg.retryStrategy(b -> b.maxAttempts(1)))
               .build();
           S3AsyncClient secondWithFirstCreds = S3AsyncClient.builder()
               .httpClient(secondHttp)
               .endpointOverride(second.getEndpoint())
               .credentialsProvider(credentialsProvider(first))
               .region(Region.of(second.getRegion()))
               .forcePathStyle(true)
               .overrideConfiguration(cfg -> cfg.retryStrategy(b -> b.maxAttempts(1)))
               .build()) {
        assertSuccess(firstS3.createBucket(r -> r.bucket(sharedBucket)).get());
        assertSuccess(secondS3.createBucket(r -> r.bucket(sharedBucket)).get());
        assertSuccess(firstS3.createBucket(r -> r.bucket(firstOnlyBucket)).get());

        assertSuccess(firstS3.putObject(
            r -> r.bucket(sharedBucket).key(sharedKey),
            AsyncRequestBody.fromString(firstPayload)
        ).get());
        assertSuccess(secondS3.putObject(
            r -> r.bucket(sharedBucket).key(sharedKey),
            AsyncRequestBody.fromString(secondPayload)
        ).get());

        try (ResponseInputStream<GetObjectResponse> firstStream = firstS3.getObject(
            r -> r.bucket(sharedBucket).key(sharedKey),
            AsyncResponseTransformer.toBlockingInputStream()
        ).get()) {
          assertThat(firstStream).hasContent(firstPayload);
        }
        try (ResponseInputStream<GetObjectResponse> secondStream = secondS3.getObject(
            r -> r.bucket(sharedBucket).key(sharedKey),
            AsyncResponseTransformer.toBlockingInputStream()
        ).get()) {
          assertThat(secondStream).hasContent(secondPayload);
        }

        ListBucketsResponse firstBuckets = firstS3.listBuckets().get();
        assertSuccess(firstBuckets);
        assertThat(firstBuckets.buckets())
            .extracting(Bucket::name)
            .containsExactlyInAnyOrder(sharedBucket, firstOnlyBucket);

        ListBucketsResponse secondBuckets = secondS3.listBuckets().get();
        assertSuccess(secondBuckets);
        assertThat(secondBuckets.buckets())
            .extracting(Bucket::name)
            .containsExactly(sharedBucket);

        assertThatThrownBy(() -> secondS3.headBucket(r -> r.bucket(firstOnlyBucket)).join())
            .hasCauseInstanceOf(NoSuchBucketException.class);

        assertThatThrownBy(() -> secondWithFirstTls.listBuckets().join())
            .satisfies(thrown -> assertThat(ExceptionUtils.getThrowableList(thrown))
                .anyMatch(SSLHandshakeException.class::isInstance));

        assertThatThrownBy(() -> secondWithFirstCreds.listBuckets().join())
            .hasCauseInstanceOf(S3Exception.class)
            .satisfies(thrown -> {
              S3Exception s3Exception = (S3Exception) thrown.getCause();
              assertThat(s3Exception.statusCode()).isEqualTo(403);
            });
      }
    }
  }

  @Test
  public void shutdownRemovesContainerAndClearsState() throws Exception {
    DockerClient dockerClient = DockerClientFactory.instance().client();

    try (AwsEmulatorContainer container = new AwsEmulatorContainer()) {
      assertThat(container.isRunning()).isFalse();
      assertThat(container.getContainerId()).isNull();
      assertThat(container.getAccessKey()).isNull();
      assertThat(container.getSecretKey()).isNull();
      assertThat(container.getCaCertificatePem()).isNull();
      assertThat(container.getTrustStorePkcs12()).isNull();
      assertThatThrownBy(container::getTrustStore).isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(container::getTrustManagerFactory).isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(container::getEndpoint).isInstanceOf(IllegalStateException.class);

      container.start();
      String containerId = container.getContainerId();

      assertThat(container.isRunning()).isTrue();
      assertThat(containerId).isNotBlank();
      assertThat(container.getEndpoint()).hasScheme("https");
      assertThat(container.getAccessKey()).startsWith("EMULATOR");
      assertThat(container.getSecretKey()).isNotBlank();
      assertThat(container.getCaCertificatePem()).isNotEmpty();
      assertThat(container.getTrustStorePkcs12()).isNotEmpty();
      assertThat(container.getTrustStore().size()).isGreaterThanOrEqualTo(1);
      assertThat(container.getTrustManagerFactory().getTrustManagers()).isNotEmpty();
      assertThat(
          dockerClient.listContainersCmd()
              .withShowAll(true)
              .withIdFilter(List.of(containerId))
              .exec()
      ).hasSize(1);

      container.stop();

      assertThat(container.isRunning()).isFalse();
      assertThat(container.getContainerId()).isNull();
      assertThat(container.getAccessKey()).isNull();
      assertThat(container.getSecretKey()).isNull();
      assertThat(container.getCaCertificatePem()).isNull();
      assertThat(container.getTrustStorePkcs12()).isNull();
      assertThatThrownBy(container::getTrustStore).isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(container::getTrustManagerFactory).isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(container::getEndpoint).isInstanceOf(IllegalStateException.class);
      assertThat(
          dockerClient.listContainersCmd()
              .withShowAll(true)
              .withIdFilter(List.of(containerId))
              .exec()
      ).isEmpty();
    }
  }

  private static SdkAsyncHttpClient nettyClientFor(final AwsEmulatorContainer container) {
    return NettyNioAsyncHttpClient.builder()
        .tlsTrustManagersProvider(container.getTrustManagerFactory()::getTrustManagers)
        .build();
  }

  private static void assertS3CreatePutGet(final S3AsyncClient s3Client) throws Throwable {
    final String bucketName = "test-bucket-" + UUID.randomUUID();
    final String key = "test-key-" + UUID.randomUUID();
    final String payload = "test-payload-" + UUID.randomUUID();

    CreateBucketResponse createBucketResponse = s3Client.createBucket(request -> request.bucket(bucketName)).get();
    assertSuccess(createBucketResponse);

    PutObjectResponse putObjectResponse = s3Client.putObject(
        request -> request.bucket(bucketName).key(key),
        AsyncRequestBody.fromString(payload)
    ).get();
    assertSuccess(putObjectResponse);

    try (ResponseInputStream<GetObjectResponse> responseInputStream = s3Client.getObject(
        request -> request.bucket(bucketName).key(key),
        AsyncResponseTransformer.toBlockingInputStream()
    ).get()) {
      assertThat(responseInputStream).hasContent(payload);
    }
  }

  private static S3AsyncClient createS3Client(final SdkAsyncHttpClient sdkHttpClient) {
    return createS3Client(sdkHttpClient, AWS_EMULATOR);
  }

  private static S3AsyncClient createS3Client(final SdkAsyncHttpClient sdkHttpClient,
                                            final AwsEmulatorContainer container) {
    return configure(S3AsyncClient.builder().httpClient(sdkHttpClient), container)
        .forcePathStyle(true)
        .build();
  }

  private static DynamoDbAsyncClient createDynamoDbClient(final SdkAsyncHttpClient sdkHttpClient) {
    return configure(DynamoDbAsyncClient.builder().httpClient(sdkHttpClient), AWS_EMULATOR).build();
  }

  private static AwsCredentialsProvider credentialsProvider() {
    return credentialsProvider(AWS_EMULATOR);
  }

  private static AwsCredentialsProvider credentialsProvider(final AwsEmulatorContainer container) {
    return StaticCredentialsProvider.create(
        AwsBasicCredentials.create(container.getAccessKey(), container.getSecretKey())
    );
  }

  private static <B extends AwsClientBuilder<?, ?>> B configure(final B builder,
                                                                 final AwsEmulatorContainer container) {
    builder.endpointOverride(container.getEndpoint())
        .credentialsProvider(credentialsProvider(container))
        .region(Region.of(container.getRegion()));
    return builder;
  }

}
