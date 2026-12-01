package io.github.sullis.testcontainers.playground;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.cassandra.CassandraContainer;
import org.testcontainers.utility.DockerImageName;

import static org.assertj.core.api.Assertions.assertThat;


public class CassandraTest {

  private static final CassandraContainer CASSANDRA = new CassandraContainer(DockerImageName.parse("cassandra:5.0.9"));

  @BeforeAll
  public static void startCassandra() {
    CASSANDRA.start();
  }

  @AfterAll
  public static void stopCassandra() {
    if (CASSANDRA != null) {
      CASSANDRA.stop();
    }
  }

  @Test
  public void releaseVersion() {
    try (CqlSession session = createSession()) {
      ResultSet resultSet = session.execute("SELECT release_version FROM system.local");
      Row row = resultSet.one();
      assertThat(row).isNotNull();
      assertThat(row.getString("release_version")).startsWith("5.0.");
    }
  }

  @Test
  public void keyspaceTableAndCrud() {
    final String keyspace = "ks_" + UUID.randomUUID().toString().replace("-", "");
    final UUID id = UUID.randomUUID();

    try (CqlSession session = createSession()) {
      session.execute(
          "CREATE KEYSPACE " + keyspace
              + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
      session.execute(
          "CREATE TABLE " + keyspace + ".users (id uuid PRIMARY KEY, name text, city text)");

      PreparedStatement insertStmt = session.prepare(
          "INSERT INTO " + keyspace + ".users (id, name, city) VALUES (?, ?, ?)");
      session.execute(insertStmt.bind(id, "Alice", "Seattle"));

      PreparedStatement selectStmt = session.prepare(
          "SELECT id, name, city FROM " + keyspace + ".users WHERE id = ?");
      Row row = session.execute(selectStmt.bind(id)).one();
      assertThat(row).isNotNull();
      assertThat(row.getUuid("id")).isEqualTo(id);
      assertThat(row.getString("name")).isEqualTo("Alice");
      assertThat(row.getString("city")).isEqualTo("Seattle");

      PreparedStatement deleteStmt = session.prepare(
          "DELETE FROM " + keyspace + ".users WHERE id = ?");
      session.execute(deleteStmt.bind(id));

      assertThat(session.execute(selectStmt.bind(id)).one()).isNull();

      session.execute("DROP KEYSPACE " + keyspace);
    }
  }

  private static CqlSession createSession() {
    return CqlSession.builder()
        .addContactPoint(CASSANDRA.getContactPoint())
        .withLocalDatacenter(CASSANDRA.getLocalDatacenter())
        .build();
  }

}
