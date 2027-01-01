#!/usr/bin/env python

# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import os
import subprocess
import time
import unittest

import pytest
import test.constants as constants
from common import detect_compose_command

class DockerSanityTest(unittest.TestCase):
    IMAGE="apache/kafka"
    IMAGE_TYPE="jvm"
    FIXTURES_DIR="."
    CONTAINER_RUNTIME="docker"
    COMPOSE_COMMAND=None

    def compose_command(self):
        if self.COMPOSE_COMMAND is None:
            return detect_compose_command(self.CONTAINER_RUNTIME)
        return self.COMPOSE_COMMAND

    def resume_container(self):
        subprocess.run([self.CONTAINER_RUNTIME, "start", constants.BROKER_CONTAINER])

    def stop_container(self) -> None:
        subprocess.run([self.CONTAINER_RUNTIME, "stop", constants.BROKER_CONTAINER])

    def update_file(self, filename, old_string, new_string):
        with open(filename) as f:
            s = f.read()
        with open(filename, 'w') as f:
            s = s.replace(old_string, new_string)
            f.write(s)

    def start_compose(self, filename) -> None:
        self.update_file(filename, "image: {$IMAGE}", f"image: {self.IMAGE}")
        self.update_file(f"{self.FIXTURES_DIR}/{constants.SSL_CLIENT_CONFIG}", "{$DIR}", self.FIXTURES_DIR)
        subprocess.run(self.compose_command() + ["-f", filename, "up", "-d"])

    def destroy_compose(self, filename) -> None:
        subprocess.run(self.compose_command() + ["-f", filename, "down"])
        self.update_file(filename, f"image: {self.IMAGE}", "image: {$IMAGE}")
        self.update_file(f"{self.FIXTURES_DIR}/{constants.SSL_CLIENT_CONFIG}", self.FIXTURES_DIR, "{$DIR}")

    def create_topic(self, topic, command_config, create_options=()):
        command = [f"{self.FIXTURES_DIR}/{constants.KAFKA_TOPICS}", "--create", "--topic", topic]
        command.extend(command_config)
        command.extend(create_options)
        subprocess.run(command)
        check_command = [f"{self.FIXTURES_DIR}/{constants.KAFKA_TOPICS}", "--list"]
        check_command.extend(command_config)
        output = subprocess.check_output(check_command)
        if topic in output.decode("utf-8"):
            return True
        return False
        
    def produce_message(self, topic, producer_config, key, value):
        command = ["echo", f'"{key}:{value}"', "|", f"{self.FIXTURES_DIR}/{constants.KAFKA_CONSOLE_PRODUCER}", "--topic", topic, "--reader-property", "'parse.key=true'", "--reader-property", "'key.separator=:'", "--timeout", f"{constants.CLIENT_TIMEOUT}"]
        command.extend(producer_config)
        subprocess.run(["bash", "-c", " ".join(command)])
    
    def consume_message(self, topic, consumer_config, max_messages=1):
        command = [f"{self.FIXTURES_DIR}/{constants.KAFKA_CONSOLE_CONSUMER}", "--topic", topic, "--formatter-property", "'print.key=true'", "--formatter-property", "'key.separator=:'", "--from-beginning", "--max-messages", str(max_messages), "--timeout-ms", f"{constants.CLIENT_TIMEOUT}"]
        command.extend(consumer_config)
        message = subprocess.check_output(["bash", "-c", " ".join(command)])
        return message.decode("utf-8").strip()
    
    def consume_share_message(self, topic, consumer_config):
        command = [f"{self.FIXTURES_DIR}/{constants.KAFKA_CONSOLE_SHARE_CONSUMER}", "--topic", topic, "--formatter-property", "'print.key=true'", "--formatter-property", "'key.separator=:'", "--max-messages", "1", "--timeout-ms", f"{constants.CLIENT_TIMEOUT}"]
        command.extend(consumer_config)
        message = subprocess.check_output(["bash", "-c", " ".join(command)])
        return message.decode("utf-8").strip()

    def set_share_group_offset_reset_strategy(self, group_id, strategy, command_config):
        # Set the offset reset strategy for the share group.
        offset_reset_config = f"share.auto.offset.reset={strategy}"
        command = [f"{self.FIXTURES_DIR}/{constants.KAFKA_CONFIGS}", "--group", group_id, "--alter", "--add-config", offset_reset_config]
        command.extend(command_config)
        subprocess.run(["bash", "-c", " ".join(command)], check=True)

        # Wait for a broker to report the updated strategy.
        describe = [f"{self.FIXTURES_DIR}/{constants.KAFKA_CONFIGS}", "--group", group_id, "--describe", "--all"]
        describe.extend(command_config)
        deadline = time.monotonic() + constants.SHARE_GROUP_CONFIG_TIMEOUT_SECONDS
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            try:
                configs = subprocess.check_output(["bash", "-c", " ".join(describe)], timeout=remaining).decode("utf-8")
            except subprocess.TimeoutExpired:
                break
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            # Match the actual config value, ignoring synonyms.
            if any(line.strip().startswith(f"{offset_reset_config} ") for line in configs.splitlines()):
                return
            time.sleep(min(1, remaining))
        raise AssertionError(f"Timed out waiting for {offset_reset_config} to become visible for group {group_id}")

    def get_metrics(self, jmx_tool_config):
        command = [f"{self.FIXTURES_DIR}/{constants.KAFKA_RUN_CLASS}", constants.JMX_TOOL]
        command.extend(jmx_tool_config)
        message = subprocess.check_output(["bash", "-c", " ".join(command)])
        return message.decode("utf-8").strip().split()
    
    def broker_metrics_flow(self):
        print(f"Running {constants.BROKER_METRICS_TESTS}")
        errors = []
        try:
            self.assertTrue(self.create_topic(constants.BROKER_METRICS_TEST_TOPIC, ["--bootstrap-server", "localhost:9092"]))
        except AssertionError as e:
            errors.append(constants.BROKER_METRICS_ERROR_PREFIX + str(e))
            return errors
        jmx_tool_config = ["--one-time", "--object-name", "kafka.server:type=BrokerTopicMetrics,name=MessagesInPerSec", "--jmx-url", "service:jmx:rmi:///jndi/rmi://:9101/jmxrmi"]
        metrics_before_message = self.get_metrics(jmx_tool_config)
        try:
            self.assertEqual(len(metrics_before_message), 2)
            self.assertEqual(metrics_before_message[0], constants.BROKER_METRICS_HEADING)
        except AssertionError as e:
            errors.append(constants.BROKER_METRICS_ERROR_PREFIX + str(e))
            return errors

        producer_config = ["--bootstrap-server", "localhost:9092", "--command-property", "client.id=host"]
        self.produce_message(constants.BROKER_METRICS_TEST_TOPIC, producer_config, "key", "message")
        consumer_config = ["--bootstrap-server", "localhost:9092", "--command-property", "auto.offset.reset=earliest"]
        message = self.consume_message(constants.BROKER_METRICS_TEST_TOPIC, consumer_config)
        try:
            self.assertEqual(message, "key:message")
        except AssertionError as e:
            errors.append(constants.BROKER_METRICS_ERROR_PREFIX + str(e))
            return errors
        
        metrics_after_message = self.get_metrics(jmx_tool_config)
        try:
            self.assertEqual(len(metrics_after_message), 2)
            self.assertEqual(metrics_after_message[0], constants.BROKER_METRICS_HEADING)
            before_metrics_data, after_metrics_data = metrics_before_message[1].split(","), metrics_after_message[1].split(",")
            self.assertEqual(len(before_metrics_data), len(after_metrics_data))
            for i in range(len(before_metrics_data)):
                if after_metrics_data[i].replace(".", "").isnumeric():
                    self.assertGreaterEqual(float(after_metrics_data[i]), float(before_metrics_data[i]))
                else:
                    self.assertEqual(after_metrics_data[i], before_metrics_data[i])
        except AssertionError as e:
            errors.append(constants.BROKER_METRICS_ERROR_PREFIX + str(e))

        return errors

    def consumer_group_protocol_flow(self):
        print(f"Running {constants.CONSUMER_GROUP_PROTOCOL_TESTS}")
        errors = []
        try:
            self.assertTrue(self.create_topic(constants.CONSUMER_GROUP_PROTOCOL_TOPIC, ["--bootstrap-server", "localhost:9092"]))
        except AssertionError as e:
            errors.append(constants.CONSUMER_GROUP_PROTOCOL_ERROR_PREFIX + str(e))
            return errors

        producer_config = ["--bootstrap-server", "localhost:9092", "--command-property", "client.id=host"]
        self.produce_message(constants.CONSUMER_GROUP_PROTOCOL_TOPIC, producer_config, "key", "message")
        consumer_config = ["--bootstrap-server", "localhost:9092", "--group", constants.CONSUMER_GROUP_PROTOCOL_GROUP_ID, "--command-property", "group.protocol=consumer"]
        message = self.consume_message(constants.CONSUMER_GROUP_PROTOCOL_TOPIC, consumer_config)
        try:
            self.assertEqual(message, "key:message")
        except AssertionError as e:
            errors.append(constants.CONSUMER_GROUP_PROTOCOL_ERROR_PREFIX + str(e))

        return errors

    def share_group_protocol_flow(self):
        print(f"Running {constants.SHARE_GROUP_PROTOCOL_TESTS}")
        errors = []
        try:
            self.assertTrue(self.create_topic(constants.SHARE_GROUP_PROTOCOL_TOPIC, ["--bootstrap-server", "localhost:9092"]))
            # Configure earliest before the first share fetch initializes the share partition.
            self.set_share_group_offset_reset_strategy(constants.SHARE_GROUP_PROTOCOL_GROUP_ID, "earliest", ["--bootstrap-server", "localhost:9092"])
        except AssertionError as e:
            errors.append(constants.SHARE_GROUP_PROTOCOL_ERROR_PREFIX + str(e))
            return errors

        producer_config = ["--bootstrap-server", "localhost:9092", "--command-property", "client.id=host"]
        self.produce_message(constants.SHARE_GROUP_PROTOCOL_TOPIC, producer_config, "key", "message")
        consumer_config = ["--bootstrap-server", "localhost:9092", "--group", constants.SHARE_GROUP_PROTOCOL_GROUP_ID]
        message = self.consume_share_message(constants.SHARE_GROUP_PROTOCOL_TOPIC, consumer_config)
        try:
            self.assertEqual(message, "key:message")
        except AssertionError as e:
            errors.append(constants.SHARE_GROUP_PROTOCOL_ERROR_PREFIX + str(e))

        return errors

    def secure_flow(self, broker_port, client_config, test_name, test_error_prefix, topic):
        print(f"Running {test_name}")
        errors = []
        try:
            self.assertTrue(self.create_topic(topic, ["--bootstrap-server", broker_port, "--command-config", f"{self.FIXTURES_DIR}/{client_config}"]))
        except AssertionError as e:
            errors.append(test_error_prefix + str(e))
            return errors

        producer_config = ["--bootstrap-server", broker_port,
                           "--command-config", f"{self.FIXTURES_DIR}/{client_config}"]
        self.produce_message(topic, producer_config, "key", "message")

        consumer_config = [
            "--bootstrap-server", broker_port,
            "--command-property", "auto.offset.reset=earliest",
            "--command-config", f"{self.FIXTURES_DIR}/{client_config}",
        ]
        message = self.consume_message(topic, consumer_config)
        try:
            self.assertEqual(message, "key:message")
        except AssertionError as e:
            errors.append(test_error_prefix + str(e))

        return errors

    def compression_flow(self):
        errors = []
        bootstrap_config = ["--bootstrap-server", "localhost:9092"]
        topic = constants.COMPRESSION_TOPIC
        max_message_bytes = 1024
        try:
            self.assertTrue(self.create_topic(topic, bootstrap_config, create_options=["--config", f"max.message.bytes={max_message_bytes}"]))
            expected_messages = []
            for codec in constants.COMPRESSION_TYPES:
                print(f"Running {constants.COMPRESSION_TESTS} for {codec}")
                producer_config = bootstrap_config + ["--compression-codec", codec]
                # Make the value twice the topic's size limit so the batch must be compressed to fit.
                value = f"message-{codec}".ljust(max_message_bytes * 2, "x")
                self.produce_message(topic, producer_config, "key", value)
                expected_messages.append(f"key:{value}")

            messages = self.consume_message(topic, bootstrap_config, max_messages=len(expected_messages))
            self.assertEqual(messages.splitlines(), expected_messages)
        except (AssertionError, subprocess.CalledProcessError) as e:
            errors.append(f"{constants.COMPRESSION_ERROR_PREFIX} {e}")

        return errors

    def broker_restart_flow(self):
        print(f"Running {constants.BROKER_RESTART_TESTS}")
        errors = []
        
        try:
            self.assertTrue(self.create_topic(constants.BROKER_RESTART_TEST_TOPIC, ["--bootstrap-server", "localhost:9092"]))
        except AssertionError as e:
            errors.append(constants.BROKER_RESTART_ERROR_PREFIX + str(e))
            return errors
        
        producer_config = ["--bootstrap-server", "localhost:9092", "--command-property", "client.id=host"]
        self.produce_message(constants.BROKER_RESTART_TEST_TOPIC, producer_config, "key", "message")

        print("Stopping Container")
        self.stop_container()
        print("Resuming Container")
        self.resume_container()

        consumer_config = ["--bootstrap-server", "localhost:9092", "--command-property", "auto.offset.reset=earliest"]
        message = self.consume_message(constants.BROKER_RESTART_TEST_TOPIC, consumer_config)
        try:
            self.assertEqual(message, "key:message")
        except AssertionError as e:
            errors.append(constants.BROKER_RESTART_ERROR_PREFIX + str(e))
        
        return errors

    def execute(self):
        total_errors = []
        try:
            total_errors.extend(self.broker_metrics_flow())
        except Exception as e:
            print(constants.BROKER_METRICS_ERROR_PREFIX, str(e))
            total_errors.append(str(e))
        try:
            total_errors.extend(self.consumer_group_protocol_flow())
        except Exception as e:
            print(constants.CONSUMER_GROUP_PROTOCOL_ERROR_PREFIX, str(e))
            total_errors.append(str(e))
        try:
            total_errors.extend(self.share_group_protocol_flow())
        except Exception as e:
            print(constants.SHARE_GROUP_PROTOCOL_ERROR_PREFIX, str(e))
            total_errors.append(str(e))
        try:
            total_errors.extend(self.secure_flow('localhost:9093', constants.SSL_CLIENT_CONFIG, constants.SSL_FLOW_TESTS, constants.SSL_ERROR_PREFIX, constants.SSL_TOPIC))
        except Exception as e:
            print(constants.SSL_ERROR_PREFIX, str(e))
            total_errors.append(str(e))
        try:
            total_errors.extend(self.secure_flow('localhost:9094', constants.SSL_CLIENT_CONFIG, constants.FILE_INPUT_FLOW_TESTS, constants.FILE_INPUT_ERROR_PREFIX, constants.FILE_INPUT_TOPIC))
        except Exception as e:
            print(constants.FILE_INPUT_ERROR_PREFIX, str(e))
            total_errors.append(str(e))
        try:
            total_errors.extend(self.secure_flow('localhost:9095', constants.SASL_CLIENT_CONFIG, constants.SASL_FLOW_TESTS, constants.SASL_ERROR_PREFIX, constants.SASL_TOPIC))
        except Exception as e:
            print(constants.SASL_ERROR_PREFIX, str(e))
            total_errors.append(str(e))
        try:
            total_errors.extend(self.compression_flow())
        except Exception as e:
            print(constants.COMPRESSION_ERROR_PREFIX, str(e))
            total_errors.append(str(e))
        try:
            total_errors.extend(self.broker_restart_flow())
        except Exception as e:
            print(constants.BROKER_RESTART_ERROR_PREFIX, str(e))
            total_errors.append(str(e))
        
        self.assertEqual(total_errors, [])

class DockerSanityTestCombinedMode(DockerSanityTest):
    def setUp(self) -> None:
        self.start_compose(f"{self.FIXTURES_DIR}/{constants.COMBINED_MODE_COMPOSE}")
    def tearDown(self) -> None:
        self.destroy_compose(f"{self.FIXTURES_DIR}/{constants.COMBINED_MODE_COMPOSE}")
    def test_bed(self):
        self.execute()

class DockerStreamsTest(DockerSanityTest):
    def setUp(self) -> None:
        if self.IMAGE_TYPE != "jvm":
            self.skipTest("native image has no JVM")
        self.start_compose(f"{self.FIXTURES_DIR}/{constants.COMBINED_MODE_COMPOSE}")

    def tearDown(self) -> None:
        self.destroy_compose(f"{self.FIXTURES_DIR}/{constants.COMBINED_MODE_COMPOSE}")

    def test_wordcount_with_rocksdb(self):
        input_topic = "streams-plaintext-input"
        output_topic = "streams-wordcount-output"
        bootstrap = ["--bootstrap-server", "localhost:9092"]
        for topic in (input_topic, output_topic):
            self.assertTrue(self.create_topic(topic, bootstrap))

        exec_command = [self.CONTAINER_RUNTIME, "exec", constants.BROKER_CONTAINER]
        try:
            # Use the internal listener so Streams can reach every broker from inside the container.
            subprocess.run([
                self.CONTAINER_RUNTIME, "exec", "--detach", constants.BROKER_CONTAINER, "sh", "-c",
                "printf '%s\\n' 'bootstrap.servers=broker1:29092' > /tmp/wordcount.properties && "
                "exec /opt/kafka/bin/kafka-run-class.sh "
                "org.apache.kafka.streams.examples.wordcount.WordCountDemo /tmp/wordcount.properties "
                "> /tmp/wordcount.log 2>&1",
            ], check=True, capture_output=True, text=True, timeout=60)
            self.produce_message(input_topic, bootstrap, "key", "kafka")
            output = self.consume_message(output_topic, bootstrap + [
                "--key-deserializer", "org.apache.kafka.common.serialization.StringDeserializer",
                "--value-deserializer", "org.apache.kafka.common.serialization.LongDeserializer",
            ])
            self.assertEqual(output, "kafka:1")
        finally:
            try:
                logs = subprocess.run(exec_command + ["cat", "/tmp/wordcount.log"],
                                      capture_output=True, text=True, timeout=30)
                print(logs.stdout + logs.stderr)
            except (OSError, subprocess.TimeoutExpired) as e:
                print(f"Failed to collect WordCount logs: {e}")

class DockerSanityTestIsolatedMode(DockerSanityTest):
    def setUp(self) -> None:
        self.start_compose(f"{self.FIXTURES_DIR}/{constants.ISOLATED_MODE_COMPOSE}")
    def tearDown(self) -> None:
        self.destroy_compose(f"{self.FIXTURES_DIR}/{constants.ISOLATED_MODE_COMPOSE}")
    def test_bed(self):
        self.execute()

class DockerSanityTestDefaultMode(DockerSanityTest):
    def setUp(self) -> None:
        self.start_compose(f"{self.FIXTURES_DIR}/{constants.DEFAULT_MODE_COMPOSE}")
    def tearDown(self) -> None:
        self.destroy_compose(f"{self.FIXTURES_DIR}/{constants.DEFAULT_MODE_COMPOSE}")
    def test_bed(self):
        self.execute()

    def plaintext_flow(self):
        print(f"Running {constants.PLAINTEXT_FLOW_TESTS}")
        errors = []
        try:
            self.assertTrue(self.create_topic(constants.PLAINTEXT_TOPIC, ["--bootstrap-server", "localhost:9092"]))
        except AssertionError as e:
            errors.append(constants.PLAINTEXT_ERROR_PREFIX + str(e))
            return errors

        producer_config = ["--bootstrap-server", "localhost:9092"]
        self.produce_message(constants.PLAINTEXT_TOPIC, producer_config, "key", "message")
        consumer_config = ["--bootstrap-server", "localhost:9092", "--command-property", "auto.offset.reset=earliest"]
        message = self.consume_message(constants.PLAINTEXT_TOPIC, consumer_config)
        try:
            self.assertEqual(message, "key:message")
        except AssertionError as e:
            errors.append(constants.PLAINTEXT_ERROR_PREFIX + str(e))
        return errors

    def execute(self):
        total_errors = []
        try:
            total_errors.extend(self.plaintext_flow())
        except Exception as e:
            print(constants.PLAINTEXT_ERROR_PREFIX, str(e))
            total_errors.append(str(e))
        try:
            total_errors.extend(self.broker_restart_flow())
        except Exception as e:
            print(constants.BROKER_RESTART_ERROR_PREFIX, str(e))
            total_errors.append(str(e))
        self.assertEqual(total_errors, [])

def run_tests(image, mode, fixtures_dir, container_runtime="docker", compose_command=None):
    DockerSanityTest.IMAGE = image
    DockerSanityTest.IMAGE_TYPE = mode
    DockerSanityTest.FIXTURES_DIR = fixtures_dir
    DockerSanityTest.CONTAINER_RUNTIME = container_runtime
    DockerSanityTest.COMPOSE_COMMAND = compose_command or detect_compose_command(container_runtime)

    cur_directory = os.path.dirname(os.path.realpath(__file__))
    report_path = f"{cur_directory}/report_{mode}.html"

    class ReportTitlePlugin:
        @pytest.hookimpl(optionalhook=True)
        def pytest_html_report_title(self, report):
            report.title = f"Test Report: Apache Kafka {mode.capitalize()} Docker Image"

    return pytest.main([
        "--pyargs",
        __name__,
        f"--html={report_path}",
        "--self-contained-html",
        "--capture=tee-sys",
        "-p",
        "no:cacheprovider",
    ], plugins=[ReportTitlePlugin()])
