package com.ram.vertx;

import io.vertx.core.AbstractVerticle;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.RoutingContext;
import io.vertx.ext.web.handler.BodyHandler;
import io.vertx.jdbcclient.JDBCConnectOptions;
import io.vertx.jdbcclient.JDBCPool;
import io.vertx.kafka.client.producer.KafkaProducer;
import io.vertx.kafka.client.producer.KafkaProducerRecord;
import io.vertx.sqlclient.PoolOptions;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.Tuple;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

public class MainVerticle extends AbstractVerticle {

    private JDBCPool jdbcPool;
    private KafkaProducer<String, String> kafkaProducer;

    @Override
    public void start(Promise<Void> startPromise) {
        jdbcPool = createJdbcPool();
        kafkaProducer = createKafkaProducer();
        Router router = Router.router(vertx);

        // Standard: body parsing + limits (helps prevent oversized payload abuse)
        router.route().handler(BodyHandler.create().setBodyLimit(1_000_000));

        // Basic request correlation id (enterprise-grade observability pattern)
        router.route().handler(this::correlationId);

        // Routes
        router.get("/health").handler(this::health);
        router.post("/api/echo").handler(this::echo);
        router.get("/api/users").handler(this::listUsers);
        router.post("/api/users").handler(this::createUser);
        router.post("/api/kafka/publish").handler(this::publishKafka);

        // Global failure handler (single error contract)
        router.route().failureHandler(this::failureHandler);

        int port = config().getInteger("http.port", 8888);
        initDatabase()
                .compose(v -> vertx.createHttpServer()
                        .requestHandler(router)
                        .listen(port))
                .onSuccess(server -> {
                    System.out.println("HTTP server started on port " + server.actualPort());
                    startPromise.complete();
                })
                .onFailure(startPromise::fail);
    }

    @Override
    public void stop() {
        if (jdbcPool != null) {
            jdbcPool.close();
        }
        if (kafkaProducer != null) {
            kafkaProducer.close();
        }
    }

    private JDBCPool createJdbcPool() {
        JDBCConnectOptions connectOptions = new JDBCConnectOptions()
                .setJdbcUrl(config().getString("jdbc.url", "jdbc:h2:mem:vertx;DB_CLOSE_DELAY=-1"))
                .setUser(config().getString("jdbc.user", "sa"))
                .setPassword(config().getString("jdbc.password", ""));

        PoolOptions poolOptions = new PoolOptions()
                .setMaxSize(config().getInteger("jdbc.pool.size", 8));

        return JDBCPool.pool(vertx, connectOptions, poolOptions);
    }

    private KafkaProducer<String, String> createKafkaProducer() {
        Map<String, String> config = new HashMap<>();
        config.put("bootstrap.servers", config().getString("kafka.bootstrap.servers", "localhost:9092"));
        config.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        config.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        config.put("acks", "1");
        return KafkaProducer.create(vertx, config);
    }

    private Future<Void> initDatabase() {
        // Bootstraps schema + seeds data once for demos/local use
        String createTable = """
                CREATE TABLE IF NOT EXISTS users (
                  id IDENTITY PRIMARY KEY,
                  name VARCHAR(255) NOT NULL
                )
                """;

        return jdbcPool
                .withTransaction(conn -> conn.query(createTable).execute()
                        .compose(v -> conn.query("SELECT COUNT(*) AS cnt FROM users").execute())
                        .compose(rows -> {
                            Row firstRow = rows.iterator().next();
                            long count = firstRow.getLong("CNT");
                            if (count > 0) {
                                return Future.succeededFuture();
                            }
                            return conn.preparedQuery("INSERT INTO users (name) VALUES (?), (?), (?)")
                                    .execute(Tuple.of("Alice", "Bob", "Charlie"))
                                    .mapEmpty();
                        }))
                .mapEmpty();
    }

    private void correlationId(RoutingContext ctx) {
        String cid = ctx.request().getHeader("x-correlation-id");
        if (cid == null || cid.isBlank()) {
            cid = UUID.randomUUID().toString();
        }
        ctx.response().putHeader("x-correlation-id", cid);
        ctx.put("correlationId", cid);
        ctx.next();
    }

    private void health(RoutingContext ctx) {
        JsonObject resp = new JsonObject()
                .put("status", "UP")
                .put("service", "vertx-practice")
                .put("time", Instant.now().toString());

        ctx.response()
                .putHeader("content-type", "application/json")
                .end(resp.encode());
    }

    private void echo(RoutingContext ctx) {
        JsonObject body = ctx.body().asJsonObject();
        if (body == null) {
            ctx.fail(400, new IllegalArgumentException("Request body must be valid JSON"));
            return;
        }

        JsonObject resp = new JsonObject()
                .put("received", body)
                .put("message", "Echo successful");

        ctx.response()
                .putHeader("content-type", "application/json")
                .end(resp.encode());
    }

    private void publishKafka(RoutingContext ctx) {
        JsonObject body = ctx.body().asJsonObject();
        if (body == null) {
            ctx.fail(400, new IllegalArgumentException("Request body must be valid JSON"));
            return;
        }

        String topic = body.getString("topic");
        String key = body.getString("key");
        String value = body.getString("value", body.getString("message"));

        if (topic == null || topic.isBlank()) {
            ctx.fail(400, new IllegalArgumentException("Field 'topic' is required"));
            return;
        }
        if (value == null) {
            ctx.fail(400, new IllegalArgumentException("Field 'value' (or 'message') is required"));
            return;
        }

        KafkaProducerRecord<String, String> record = (key == null || key.isBlank())
                ? KafkaProducerRecord.create(topic, value)
                : KafkaProducerRecord.create(topic, key, value);

        kafkaProducer.send(record)
                .onSuccess(meta -> {
                    JsonObject resp = new JsonObject()
                            .put("topic", meta.getTopic())
                            .put("partition", meta.getPartition())
                            .put("offset", meta.getOffset())
                            .put("timestamp", meta.getTimestamp());

                    ctx.response()
                            .setStatusCode(202)
                            .putHeader("content-type", "application/json")
                            .end(resp.encode());
                })
                .onFailure(ctx::fail);
    }

    private void listUsers(RoutingContext ctx) {
        jdbcPool.query("SELECT id, name FROM users ORDER BY id")
                .execute()
                .onSuccess(rows -> {
                    JsonArray users = new JsonArray();
                    for (Row row : rows) {
                        users.add(new JsonObject()
                                .put("id", row.getLong("ID"))
                                .put("name", row.getString("NAME")));
                    }
                    ctx.response()
                            .putHeader("content-type", "application/json")
                            .end(new JsonObject().put("users", users).encode());
                })
                .onFailure(ctx::fail);
    }

    private void createUser(RoutingContext ctx) {
        JsonObject body = ctx.body().asJsonObject();
        String name = body != null ? body.getString("name") : null;
        if (name == null || name.isBlank()) {
            ctx.fail(400, new IllegalArgumentException("Field 'name' is required"));
            return;
        }

        String trimmedName = name.trim();
        jdbcPool.withTransaction(conn -> conn
                        .preparedQuery("INSERT INTO users (name) VALUES (?)")
                        .execute(Tuple.of(trimmedName))
                        .compose(v -> conn
                                .preparedQuery("SELECT id FROM users WHERE name = ? ORDER BY id DESC LIMIT 1")
                                .execute(Tuple.of(trimmedName)))
                        .map(rows -> {
                            Row row = rows.iterator().next();
                            return new JsonObject()
                                    .put("id", row.getLong("ID"))
                                    .put("name", trimmedName);
                        }))
                .onSuccess(resp -> ctx.response()
                        .setStatusCode(201)
                        .putHeader("content-type", "application/json")
                        .end(resp.encode()))
                .onFailure(ctx::fail);
    }

    private void failureHandler(RoutingContext ctx) {
        int status = ctx.statusCode() > 0 ? ctx.statusCode() : 500;
        Throwable t = ctx.failure();

        String msg = (t != null && t.getMessage() != null) ? t.getMessage() : "Unexpected error";
        JsonObject err = new JsonObject()
                .put("error", msg)
                .put("status", status)
                .put("correlationId", ctx.get("correlationId"));

        ctx.response()
                .setStatusCode(status)
                .putHeader("content-type", "application/json")
                .end(err.encode());
    }
}
