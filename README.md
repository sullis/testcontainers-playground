# testcontainers-playground

A Java playground for experimenting with [Testcontainers](https://java.testcontainers.org), local AWS service emulators, Toxiproxy, and Cassandra.

## What's inside

Each test class manages its container lifecycle for the class:

| Test class | Container | Service | What the test does |
|---|---|---|---|
| [`DynamoDbLocalTest`](src/test/java/io/github/sullis/testcontainers/playground/DynamoDbLocalTest.java) | `amazon/dynamodb-local:3.3.1` | DynamoDB | create table, wait until it exists, put item, get item (consistent read), delete table |
| [`S3MockTest`](src/test/java/io/github/sullis/testcontainers/playground/S3MockTest.java) | `adobe/s3mock:5.2.3` | S3 | create bucket, put object, get object as a blocking input stream |
| [`LocalstackTest`](src/test/java/io/github/sullis/testcontainers/playground/LocalstackTest.java) | `localstack/localstack:4.4.0` | Kinesis | create stream, wait until it exists, put record |
| [`LocalstackTest`](src/test/java/io/github/sullis/testcontainers/playground/LocalstackTest.java) | `localstack/localstack:4.4.0` | CloudWatch | put metric data, list metrics — currently `@Disabled` |
| [`ToxiproxyTest`](src/test/java/io/github/sullis/testcontainers/playground/ToxiproxyTest.java) | `ghcr.io/shopify/toxiproxy:2.13.0` + `amazon/dynamodb-local:3.3.1` | Toxiproxy / DynamoDB | verify version, inject downstream latency toxic, disable and re-enable proxy |
| [`CassandraTest`](src/test/java/io/github/sullis/testcontainers/playground/CassandraTest.java) | `cassandra:5.0.9` | Cassandra | verify `system.local` release version, create keyspace and table, prepared-statement insert/select/delete, drop keyspace |

LocalStack is pinned to `4.4.0`, a release from before March 2026 that runs without an auth token. Releases since `2026.3.0` require a LocalStack account and token.

The AWS service tests (`DynamoDbLocalTest`, `S3MockTest`, `LocalstackTest`, and `AwsEmulatorTest`) are parameterized to run against both AWS SDK v2 async HTTP clients:

- `NettyNioAsyncHttpClient`
- `AwsCrtAsyncHttpClient`

## Requirements

- Java 17+ (CI and `.sdkmanrc` use Java 21)
- Docker (required by Testcontainers)
- Maven

## Running the tests

```bash
mvn test
```

Surefire is configured with `forkCount=8` and `reuseForks=true`, so tests run in parallel across forks.

## Tech stack

Versions are managed in [`pom.xml`](pom.xml), which is the source of truth:

| Dependency | Version |
|---|---|
| Testcontainers (`localstack`, `toxiproxy`, `cassandra`) | 2.0.5 |
| JUnit | 6.1.3 |
| AWS SDK v2 | 2.59.11 |
| Apache Cassandra Java Driver (`java-driver-core`) | 4.19.4 |
| AssertJ | 4.0.0-M1 |
| Apache Commons Lang | 3.22.0 |
| SLF4J | 2.0.20 |
| Logback | 1.6.8 |

Dependency updates are automated with Dependabot, and CI builds on every push and pull request to `main`.

## AWS Emulator

[`AwsEmulatorTest`](src/test/java/io/github/sullis/testcontainers/playground/AwsEmulatorTest.java) runs against the official [AWS Emulator](https://aws.amazon.com/products/developer-tools/emulator/) through a custom Testcontainers module, [`AwsEmulatorContainer`](src/test/java/io/github/sullis/testcontainers/playground/AwsEmulatorContainer.java).

- AWS does not publish a container image, so the default constructor builds one on demand with `ImageFromDockerfile`. It is based on `amazonlinux:2023-minimal` plus the LTS RPM for the Docker daemon's architecture (`x86_64` or `aarch64`). You can also pass a prebuilt image name.
- All services share one HTTPS endpoint on port `9297`. The container waits for `/__admin/health` to return `ok`.
- SigV4 signature verification is on by default. Call `withAuth(false)` to turn it off, in which case the credentials are `test`/`test`. With auth on, the container reads generated credentials from the emulator's state directory.
- The container exposes the endpoint, credentials, region (`us-east-1`), CA certificate (PEM) and PKCS12 trust store, so SDK clients can trust the emulator's self-signed certificate.

Tests cover:

- S3 and DynamoDB with each async HTTP client (Netty and AWS CRT)
- S3 with the CRT S3 client
- two concurrent emulator instances
- shutdown removing the container and clearing its state

Links:

- https://aws.amazon.com/about-aws/whats-new/2026/11/aws-emulator-now-available/
- https://aws.amazon.com/products/developer-tools/emulator/
- https://docs.aws.amazon.com/emulator/latest/userguide/what-is-service.html
- https://github.com/aws/aws-emulator

## License

[Apache License 2.0](https://www.apache.org/licenses/LICENSE-2.0)

## Other projects

- https://github.com/redis-field-engineering/testcontainers-redis
- https://github.com/sullis/redis-playground
- https://github.com/sullis/valkey-playground

