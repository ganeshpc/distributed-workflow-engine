package com.workflowengine.persistence;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.containers.wait.strategy.WaitAllStrategy;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.Objects;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The engine runtime role can change rows and cannot run DDL.
 *
 * <p>Flyway applies the engine migrations as {@code workflow_migrator}.
 * {@code workflow_runtime} then fails {@code CREATE TABLE}. Tables from
 * {@code V12} ({@code visibility_task}, {@code workflow_visibility}) and
 * {@code V13} ({@code shard_lease}) are writable, because
 * {@code ALTER DEFAULT PRIVILEGES FOR ROLE} the migrator was applied before
 * Flyway created them. A table created by the migrator after migrate (a
 * stand-in for a later phase) is writable for the same reason. The container
 * superuser only bootstraps the roles. Neither application role is a superuser.
 */
@Testcontainers
class RuntimeRolePrivilegeTest {

    private static final String MIGRATOR = "workflow_migrator";
    private static final String RUNTIME = "workflow_runtime";
    private static final String MIGRATOR_PASSWORD = "migrator_test_pw";
    private static final String RUNTIME_PASSWORD = "runtime_test_pw";

    @Container
    static PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:16")
            .waitingFor(new WaitAllStrategy()
                    .withStrategy(Wait.forLogMessage(
                            ".*database system is ready to accept connections.*\\s", 2))
                    .withStrategy(Wait.forListeningPort())
                    .withStartupTimeout(Duration.ofSeconds(90)));

    @Test
    void runtimeRoleCannotRunDdlWhileFlywayAppliesAsOwner() throws Exception {
        String database = postgres.getDatabaseName();
        assertThat(database).matches("[A-Za-z0-9_]+");

        try (Connection admin = connect(postgres.getUsername(), postgres.getPassword())) {
            execute(admin, "CREATE ROLE " + MIGRATOR + " LOGIN PASSWORD '" + MIGRATOR_PASSWORD + "'");
            execute(admin, "CREATE ROLE " + RUNTIME + " LOGIN PASSWORD '" + RUNTIME_PASSWORD + "'");
            execute(admin, "REVOKE CONNECT ON DATABASE " + database + " FROM PUBLIC");
            execute(admin, "GRANT CONNECT ON DATABASE " + database + " TO " + MIGRATOR + ", " + RUNTIME);
            applyPrivilegeScript(admin, "db/engine-privileges.sql");
        }

        Flyway flyway = Flyway.configure()
                .dataSource(postgres.getJdbcUrl(), MIGRATOR, MIGRATOR_PASSWORD)
                .locations("classpath:db/migration")
                .load();
        flyway.migrate();
        assertThat(flyway.info().current().getVersion().getVersion()).isEqualTo("14");

        try (Connection admin = connect(postgres.getUsername(), postgres.getPassword())) {
            assertThat(owner(admin, "workflow_instance")).isEqualTo(MIGRATOR);
            assertThat(owner(admin, "visibility_task")).isEqualTo(MIGRATOR);
            assertThat(owner(admin, "workflow_visibility")).isEqualTo(MIGRATOR);
            assertThat(owner(admin, "shard_lease")).isEqualTo(MIGRATOR);
            assertThat(roleFlag(admin, MIGRATOR, "rolsuper")).isFalse();
            assertThat(roleFlag(admin, RUNTIME, "rolsuper")).isFalse();
        }

        try (Connection runtime = connect(RUNTIME, RUNTIME_PASSWORD)) {
            assertDenied(runtime, "CREATE TABLE phase22_should_fail (id int)");
            assertDenied(runtime, "ALTER TABLE workflow_instance ADD COLUMN phase22_hack text");
            assertDenied(runtime, "DROP TABLE workflow_instance");
            assertDenied(runtime, "SELECT count(*) FROM flyway_schema_history");
            assertThat(count(runtime, "workflow_instance")).isZero();
            execute(runtime, """
                    INSERT INTO shard_lease (shard_id, owner_id, epoch, leased_until)
                    VALUES (0, 'privilege-test', 1, NULL)
                    """);
            execute(runtime, "UPDATE shard_lease SET owner_id = 'privilege-test-2' WHERE shard_id = 0");
            execute(runtime, "DELETE FROM shard_lease WHERE shard_id = 0");
            execute(runtime, """
                    INSERT INTO visibility_task (
                        id, workflow_id, event_id, workflow_type, status, start_time, shard_id)
                    VALUES (
                        '00000000-0000-0000-0000-000000000001',
                        '00000000-0000-0000-0000-000000000002',
                        1, 'ORDER', 'PENDING', now(), 0)
                    """);
            execute(runtime, """
                    UPDATE visibility_task SET status = 'RUNNING'
                    WHERE id = '00000000-0000-0000-0000-000000000001'
                    """);
            execute(runtime, """
                    INSERT INTO workflow_visibility (
                        workflow_id, workflow_type, status, start_time, last_event_id)
                    VALUES (
                        '00000000-0000-0000-0000-000000000002',
                        'ORDER', 'RUNNING', now(), 1)
                    """);
            execute(runtime, """
                    UPDATE workflow_visibility SET status = 'COMPLETED', last_event_id = 2
                    WHERE workflow_id = '00000000-0000-0000-0000-000000000002'
                    """);
            assertThat(count(runtime, "visibility_task")).isEqualTo(1);
            assertThat(count(runtime, "workflow_visibility")).isEqualTo(1);
            execute(runtime, """
                    DELETE FROM visibility_task
                    WHERE id = '00000000-0000-0000-0000-000000000001'
                    """);
            execute(runtime, """
                    DELETE FROM workflow_visibility
                    WHERE workflow_id = '00000000-0000-0000-0000-000000000002'
                    """);
            assertThat(count(runtime, "visibility_task")).isZero();
            assertThat(count(runtime, "workflow_visibility")).isZero();
        }

        try (Connection migrator = connect(MIGRATOR, MIGRATOR_PASSWORD)) {
            execute(migrator, """
                    CREATE TABLE phase22_later (
                        id bigint GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
                        note text NOT NULL
                    )
                    """);
        }

        try (Connection runtime = connect(RUNTIME, RUNTIME_PASSWORD)) {
            execute(runtime, "INSERT INTO phase22_later (note) VALUES ('covered')");
            assertThat(count(runtime, "phase22_later")).isEqualTo(1);
            assertDenied(runtime, "DROP TABLE phase22_later");
            assertDenied(runtime, "CREATE TABLE phase22_still_denied (id int)");
        }
    }

    private static Connection connect(String username, String password) throws SQLException {
        return DriverManager.getConnection(postgres.getJdbcUrl(), username, password);
    }

    private static void applyPrivilegeScript(Connection connection, String resource) throws Exception {
        String sql;
        try (InputStream in = RuntimeRolePrivilegeTest.class.getClassLoader().getResourceAsStream(resource)) {
            sql = new String(Objects.requireNonNull(in, resource).readAllBytes(), StandardCharsets.UTF_8);
        }
        StringBuilder statement = new StringBuilder();
        for (String line : sql.lines().toList()) {
            if (line.trim().startsWith("--")) {
                continue;
            }
            statement.append(line).append('\n');
        }
        for (String command : statement.toString().split(";")) {
            if (!command.isBlank()) {
                execute(connection, command);
            }
        }
    }

    private static void execute(Connection connection, String sql) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }

    private static void assertDenied(Connection connection, String sql) {
        assertThatThrownBy(() -> execute(connection, sql))
                .isInstanceOf(SQLException.class)
                .extracting(thrown -> ((SQLException) thrown).getSQLState())
                .isEqualTo("42501");
    }

    private static long count(Connection connection, String table) throws SQLException {
        try (Statement statement = connection.createStatement();
             ResultSet rows = statement.executeQuery("SELECT count(*) FROM " + table)) {
            assertThat(rows.next()).isTrue();
            return rows.getLong(1);
        }
    }

    private static String owner(Connection connection, String table) throws SQLException {
        try (Statement statement = connection.createStatement();
             ResultSet rows = statement.executeQuery(
                     "SELECT tableowner FROM pg_tables WHERE schemaname = 'public' AND tablename = '" + table + "'")) {
            assertThat(rows.next()).isTrue();
            return rows.getString(1);
        }
    }

    private static boolean roleFlag(Connection connection, String role, String column) throws SQLException {
        try (Statement statement = connection.createStatement();
             ResultSet rows = statement.executeQuery(
                     "SELECT " + column + " FROM pg_roles WHERE rolname = '" + role + "'")) {
            assertThat(rows.next()).isTrue();
            return rows.getBoolean(1);
        }
    }
}
