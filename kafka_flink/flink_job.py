# flink_job.py
import os
import json
import datetime
import logging
import typing

from pyflink.common import WatermarkStrategy, Row
from pyflink.datastream import (
    DataStream,
    StreamExecutionEnvironment,
    RuntimeExecutionMode,
)
from pyflink.common.typeinfo import Types
from pyflink.datastream.functions import ProcessWindowFunction
from pyflink.datastream.window import TumblingProcessingTimeWindows, Time, TimeWindow
from pyflink.datastream.connectors.kafka import (
    KafkaSource,
    KafkaOffsetsInitializer,
    # KafkaSink,
    # KafkaRecordSerializationSchema,
    # DeliveryGuarantee,
)
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common import Configuration

from pyflink.table import StreamTableEnvironment, EnvironmentSettings, Schema, DataTypes


def parse_temperature(element: str):
    data = json.loads(element)
    yield (
        int(data["sensor_id"]),
        float(data["message"]["temperature"]),
    )


def create_message(element: typing.Tuple[str, str, int, float]):
    return json.dumps(dict(zip(["window_start", "window_end", "sensor_id", "avg_temperature"], element)))


class AverageWindowFunction(ProcessWindowFunction):
    def process(
        self, key, context: ProcessWindowFunction.Context, elements: typing.Iterable[str]
    ) -> typing.Iterable[typing.Tuple[str, str, int, float]]:
        window: TimeWindow = context.window()
        window_start = datetime.datetime.fromtimestamp(window.start // 1000).isoformat(
            timespec="seconds"
        )
        window_end = datetime.datetime.fromtimestamp(window.end // 1000).isoformat(
            timespec="seconds"
        )

        length, count = 0, 0

        for e in elements:
            length += e[1]
            count += 1

        avg = length / count if count else float("NaN")
        result = window_start, window_end, key, avg

        logging.info(f"AverageWindowFunction: result - {result}")
        yield Row(
            window_start=window_start,
            window_end=window_end,
            sensor_id=key,
            avg_temperature=avg
        )


def define_workflow(source_system: DataStream):
    return (
        source_system.flat_map(parse_temperature)
        .key_by(lambda x: x[0])
        .window(TumblingProcessingTimeWindows.of(Time.minutes(1)))
        .process(
            AverageWindowFunction(),
            output_type=Types.ROW_NAMED(
                ["window_start", "window_end", "sensor_id", "avg_temperature"],
                [
                    Types.STRING(),
                    Types.STRING(),
                    Types.INT(),
                    Types.DOUBLE(),
                ],
            ),
        )
    )


def create_iceberg_sink(table_env: StreamTableEnvironment):
    table_env.execute_sql("""
        CREATE CATALOG nessie_catalog WITH (
        'type' = 'iceberg',
        'catalog-type' = 'rest',
        'uri' = 'http://catalog.data-platform.svc.cluster.local:19120/iceberg/main/',
        'ref' = 'main',
        'warehouse' = 's3://warehouse/',
        's3.endpoint' = 'http://storage.data-platform.svc.cluster.local:9000',
        's3.access-key' = 'admin',
        's3.secret-key' = 'password',
        's3.path-style-access' = 'true',
        'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO'
        )
    """)

    table_env.execute_sql("USE CATALOG nessie_catalog")
    table_env.execute_sql("CREATE DATABASE IF NOT EXISTS sensor_db")
    table_env.execute_sql("USE sensor_db")

    table_env.execute_sql("""
        CREATE TABLE IF NOT EXISTS temp_avg (
            window_start STRING,
            window_end STRING,
            sensor_id INT,
            avg_temperature DOUBLE
        ) WITH (
            'format-version' = '2'
        )
    """)


if __name__ == "__main__":

    config = Configuration()
    config.set_string("python.executable", "/usr/bin/python3")
    config.set_string("python.client.executable", "/usr/bin/python3")

    env = StreamExecutionEnvironment.get_execution_environment(config)
    env.set_runtime_mode(RuntimeExecutionMode.STREAMING)
    env.enable_checkpointing(5000)
    env.set_parallelism(2)

    input_source = (
        KafkaSource.builder()
        .set_bootstrap_servers(os.getenv("BOOTSTRAP_SERVERS", "my-cluster-kafka-bootstrap.kafka.svc.cluster.local:9092"))
        .set_topics(os.getenv("INPUT_TOPIC", "sensor-topic"))
        .set_group_id(os.getenv("GROUP_ID", "flink-word-len"))
        .set_starting_offsets(KafkaOffsetsInitializer.latest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    input_stream = env.from_source(
        input_source, WatermarkStrategy.no_watermarks(), "input_source"
    )

    # output_sink = (
    #     KafkaSink.builder()
    #     .set_bootstrap_servers(os.getenv("BOOTSTRAP_SERVERS", "my-cluster-kafka-bootstrap.kafka.svc.cluster.local:9092"))
    #     .set_record_serializer(
    #         KafkaRecordSerializationSchema.builder()
    #         .set_topic(os.getenv("OUTPUT_TOPIC", "sensor-topic-flink"))
    #         .set_value_serialization_schema(SimpleStringSchema())
    #         .build()
    #     )
    #     .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)
    #     .build()
    # )

    # define_workflow(input_stream).map(
    #     create_message, output_type=Types.STRING()
    # ).sink_to(output_sink).name("output_sink")

    result_stream = define_workflow(input_stream)

    settings = EnvironmentSettings.in_streaming_mode()
    table_env = StreamTableEnvironment.create(env, environment_settings=settings)
    _ = create_iceberg_sink(table_env)

    table = table_env.from_data_stream(
        result_stream,
        Schema.new_builder()
            .column("window_start", DataTypes.STRING())
            .column("window_end", DataTypes.STRING())
            .column("sensor_id", DataTypes.INT())
            .column("avg_temperature", DataTypes.DOUBLE())
            .build()
    )

    # env.execute("sensor-flink")
    table.execute_insert("temp_avg")
