package net.pincette.json.streams;

import static java.util.Optional.ofNullable;
import static java.util.regex.Pattern.compile;
import static net.pincette.json.JsonUtil.createArrayBuilder;
import static net.pincette.json.JsonUtil.getValue;
import static net.pincette.json.JsonUtil.isObject;
import static net.pincette.json.JsonUtil.toJsonPointer;
import static net.pincette.json.streams.Common.SQLOUT;
import static net.pincette.json.streams.Logging.logStageObject;
import static net.pincette.rs.Chain.with;
import static net.pincette.rs.Flatten.flatten;
import static net.pincette.rs.Mapper.map;
import static net.pincette.rs.PassThrough.passThrough;
import static net.pincette.rs.Pipe.pipe;
import static net.pincette.rs.Util.asValue;
import static net.pincette.util.Pair.pair;
import static net.pincette.util.Util.must;
import static org.reactivestreams.FlowAdapters.toFlowPublisher;

import io.r2dbc.spi.Batch;
import io.r2dbc.spi.Connection;
import io.r2dbc.spi.ConnectionFactories;
import java.util.regex.Pattern;
import javax.json.JsonArray;
import javax.json.JsonObject;
import javax.json.JsonValue;
import net.pincette.json.JsonUtil;
import net.pincette.mongo.streams.Stage;
import net.pincette.rs.streams.Message;

class SQLOutStage {
  private static final String FIELD = "field";
  private static final Pattern FIELD_PATTERN = compile("\\{([a-zA-Z.]+)}");
  private static final String STATEMENT = "statement";
  private static final String URL = "url";

  private SQLOutStage() {}

  private static JsonArray batch(final JsonObject json, final String field) {
    return ofNullable(field)
        .map(json::getJsonArray)
        .orElseGet(() -> createArrayBuilder().add(json).build());
  }

  private static Batch createBatch(
      final JsonArray batch, final String statement, final Connection connection) {
    return batch.stream()
        .filter(JsonUtil::isObject)
        .map(JsonValue::asJsonObject)
        .map(o -> toStatement(o, statement))
        .reduce(connection.createBatch(), Batch::add, (b1, b2) -> b1);
  }

  static Stage sqlOutStage() {
    return (expression, c) -> {
      if (!isObject(expression)) {
        logStageObject(SQLOUT, expression);

        return passThrough();
      }

      final JsonObject expr = expression.asJsonObject();

      must(expr.containsKey(STATEMENT) && expr.containsKey(URL));

      final Connection connection =
          asValue(toFlowPublisher(ConnectionFactories.get(expr.getString(URL)).create()));
      final String field = expr.getString(FIELD, null);
      final String statement = expr.getString(STATEMENT);

      connection.setAutoCommit(false);

      return pipe(map((Message<String, JsonObject> m) ->
          with(toFlowPublisher(connection.beginTransaction())).map(v -> m).get()))
          .then(flatten())
          .then(
              map(m ->
                  with(toFlowPublisher(
                          createBatch(batch(m.value, field), statement, connection).execute()))
                      .map(result -> pair(result, m))
                      .get()))
          .then(flatten())
          .then(
              map(pair ->
                  with(toFlowPublisher(pair.first.getRowsUpdated())).map(l -> pair.second).get()))
          .then(flatten())
          .then(map(m -> with(toFlowPublisher(connection.commitTransaction())).map(v -> m).get()))
          .then(flatten());
    };
  }

  private static String toStatement(final JsonObject message, final String statement) {
    return FIELD_PATTERN
        .matcher(statement)
        .replaceAll(result ->
            getValue(message, toJsonPointer(result.group(1)))
                .map(JsonUtil::string)
                .orElseGet(result::group));
  }
}
