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

from kafkatest.services.kafka.util import fix_opts_for_new_jvm, get_log4j_config_param, get_log4j_config_for_tools
from kafkatest.services.performance import PerformanceService
from kafkatest.version import V_2_5_0, V_3_5_0, DEV_BRANCH, get_version


class ConsumerPerformanceService(PerformanceService):
    """
        See ConsumerPerformance tool as the source of truth on these settings, but for reference:

        "zookeeper" "The connection string for the zookeeper connection in the form host:port. Multiple URLS can
                     be given to allow fail-over. This option is only used with the old consumer."

        "topic", "REQUIRED: The topic to consume from."

        "group", "The group id to consume on."

        "fetch-size", "The maximum amount of data to fetch from a single partition per request."

        "from-latest", "If the consumer does not already have an establishedoffset to consume from,
                        start with the latest message present in the log rather than the earliest message."

        "socket-buffer-size", "The size of the tcp RECV size."

        "new-consumer", "Use the new consumer implementation."
        "command-config", "Config properties file."
    """

    # Root directory for persistent output
    PERSISTENT_ROOT = "/mnt/consumer_performance"
    LOG_DIR = os.path.join(PERSISTENT_ROOT, "logs")
    STDOUT_CAPTURE = os.path.join(PERSISTENT_ROOT, "consumer_performance.stdout")
    STDERR_CAPTURE = os.path.join(PERSISTENT_ROOT, "consumer_performance.stderr")
    LOG_FILE = os.path.join(LOG_DIR, "consumer_performance.log")
    CONFIG_FILE = os.path.join(PERSISTENT_ROOT, "consumer.properties")

    logs = {
        "consumer_performance_output": {
            "path": STDOUT_CAPTURE,
            "collect_default": True},
        "consumer_performance_stderr": {
            "path": STDERR_CAPTURE,
            "collect_default": True},
        "consumer_performance_log": {
            "path": LOG_FILE,
            "collect_default": True}
    }

    def __init__(self, context, num_nodes, kafka, topic, messages, version=DEV_BRANCH, settings={}):
        super(ConsumerPerformanceService, self).__init__(context, num_nodes)
        self.kafka = kafka
        self.security_config = kafka.security_config.client_config()
        self.topic = topic
        self.messages = messages
        self.settings = settings

        # These less-frequently used settings can be updated manually after instantiation
        self.fetch_size = None
        self.socket_buffer_size = None
        self.group = None
        self.from_latest = None

        for node in self.nodes:
            node.version = version

    def java_class_name(self, node):
        # Kafka 3.5.0 moved ConsumerPerformance from kafka.tools to org.apache.kafka.tools.
        if get_version(node) < V_3_5_0:
            return "kafka.tools.ConsumerPerformance"
        return "org.apache.kafka.tools.ConsumerPerformance"

    def args(self, version):
        """Dictionary of arguments used to start the Consumer Performance script."""
        args = {
            'topic': self.topic
        }

        if version.supports_command_config():
            args['num-records'] = self.messages
        else:
            args['messages'] = self.messages

        if version < V_2_5_0:
            args['broker-list'] = self.kafka.bootstrap_servers(self.security_config.security_protocol)
        else:
            args['bootstrap-server'] = self.kafka.bootstrap_servers(self.security_config.security_protocol)

        if self.fetch_size is not None:
            args['fetch-size'] = self.fetch_size

        if self.socket_buffer_size is not None:
            args['socket-buffer-size'] = self.socket_buffer_size

        if self.group is not None:
            args['group'] = self.group

        if self.from_latest:
            args['from-latest'] = ""

        return args

    def start_cmd(self, node):
        cmd = fix_opts_for_new_jvm(node)
        cmd += "export LOG_DIR=%s;" % ConsumerPerformanceService.LOG_DIR
        cmd += " export KAFKA_OPTS=%s;" % self.security_config.kafka_opts
        cmd += " export KAFKA_LOG4J_OPTS=\"%s%s\";" % (get_log4j_config_param(node), get_log4j_config_for_tools(node))
        cmd += " %s" % self.path.script("kafka-consumer-perf-test.sh", node)
        for key, value in self.args(node.version).items():
            cmd += " --%s %s" % (key, value)

        if node.version.supports_command_config():
            cmd += " --command-config %s" % ConsumerPerformanceService.CONFIG_FILE
        else:
            cmd += " --consumer.config %s" % ConsumerPerformanceService.CONFIG_FILE

        cmd += " 2>> %(stderr)s | tee -a %(stdout)s" % {'stdout': ConsumerPerformanceService.STDOUT_CAPTURE,
                                                        'stderr': ConsumerPerformanceService.STDERR_CAPTURE}
        return cmd

    def _worker(self, idx, node):
        node.account.ssh("mkdir -p %s" % ConsumerPerformanceService.PERSISTENT_ROOT, allow_fail=False)

        log_config = self.render(get_log4j_config_for_tools(node), log_file=ConsumerPerformanceService.LOG_FILE)
        node.account.create_file(get_log4j_config_for_tools(node), log_config)
        consumer_config = str(self.security_config)
        consumer_config += "".join("%s=%s\n" % (str(key), str(value)) for key, value in self.settings.items())
        node.account.create_file(ConsumerPerformanceService.CONFIG_FILE, consumer_config)
        self.security_config.setup_node(node)

        cmd = self.start_cmd(node)
        self.logger.debug("Consumer performance %d command: %s", idx, cmd)
        parsed_result = None
        for line in node.account.ssh_capture(cmd):
            line = line.strip()
            if not line:
                continue
            parts = line.split(',')
            if len(parts) >= 6:
                try:
                    parsed_result = {
                        'total_mb': float(parts[2]),
                        'mbps': float(parts[3]),
                        'records_per_sec': float(parts[5]),
                    }
                except (ValueError, IndexError):
                    pass

        if parsed_result is not None:
            self.results[idx-1] = parsed_result
        else:
            stderr = ""
            try:
                stderr_lines = list(node.account.ssh_capture("cat %s" % ConsumerPerformanceService.STDERR_CAPTURE))
                if stderr_lines:
                    stderr = "\nStderr: %s" % "".join(stderr_lines).strip()
            except Exception:
                pass
            raise Exception("Unable to parse consumer performance statistics on node %d.%s" % (idx, stderr))
