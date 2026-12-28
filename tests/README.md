System Integration & Performance Testing
========================================

This directory contains Kafka system integration and performance tests.
[ducktape](https://github.com/confluentinc/ducktape) is used to run the tests.  
(ducktape is a distributed testing framework which provides test runner,
result reporter and utilities to pull up and tear down services.)

Running tests using Docker or Podman
--------------------------
Docker or Podman can be used for running kafka system tests locally.
* Requirements
  - Docker or Podman with support for multi-stage builds is installed on the machine.
  - By default, the test scripts automatically build Kafka and its system test libraries before running the tests.
* Run all tests
```
bash tests/docker/run_tests.sh
```
* Run all tests with debug logging enabled (this may produce a large volume of logs)
```
_DUCKTAPE_OPTIONS="--debug" bash tests/docker/run_tests.sh | tee debug_logs.txt
```
* Run a subset of tests
```
TC_PATHS="tests/kafkatest/tests/streams tests/kafkatest/tests/tools" bash tests/docker/run_tests.sh
```
* Run a specific test file
```
TC_PATHS="tests/kafkatest/tests/client/pluggable_test.py" bash tests/docker/run_tests.sh
```
* Run multiple test files
```
TC_PATHS="tests/kafkatest/tests/client/pluggable_test.py tests/kafkatest/sanity_checks/test_console_consumer.py" bash tests/docker/run_tests.sh
```
* Run a specific test class
```
TC_PATHS="tests/kafkatest/tests/client/pluggable_test.py::PluggableConsumerTest" bash tests/docker/run_tests.sh
```
* Run a specific test method
```
TC_PATHS="tests/kafkatest/tests/client/pluggable_test.py::PluggableConsumerTest.test_start_stop" bash tests/docker/run_tests.sh
```
* Run a specific test method with specific parameters
```
TC_PATHS="tests/kafkatest/tests/streams/streams_upgrade_test.py::StreamsUpgradeTest.test_rolling_upgrade_with_2_bounces" _DUCKTAPE_OPTIONS='--parameters '\''{"from_version":"2.4.1","metadata_quorum":"COMBINED_KRAFT"}'\' bash tests/docker/run_tests.sh
```
* Run tests with a specific image name
```
image_name="ducker-ak-openjdk:default-jdk" bash tests/docker/run_tests.sh
```
* Run tests with a different JVM
```
bash tests/docker/ducker-ak up -j '<JDK_IMAGE>' && tests/docker/run_tests.sh
```
  You can customize the OpenJDK base image using the `-j` or `--jdk` parameter, otherwise a default value will be used.
* Run tests with a local image of the older Kafka releases
  - The ducker image copies the older Kafka releases from `ghcr.io/apache/kafka/system-test-deps:latest`. To test a change in `tests/docker/deps`, or to build without `ghcr.io`, build that image locally and pass it to `ducker-ak up`.
    ```
    docker build -t kafka-system-test-deps tests/docker/deps
    bash tests/docker/ducker-ak up --build-arg KAFKA_DEPS_IMAGE=kafka-system-test-deps
    ```
  - The first local build downloads about 2.3 GB. `archive.apache.org` limits the download speed and blocks clients that download too much. On an amd64 host, add `--cache-from ghcr.io/apache/kafka/system-test-deps:latest` to `docker build` to download only the releases that the published image does not have. To use a mirror, set the build args `APACHE_DIST_URL` and `MAVEN_REPO_URL`.
  - Older Podman versions, such as 4.9, keep using the `latest` image that they pulled first. To update it, run `podman pull ghcr.io/apache/kafka/system-test-deps:latest`.
* Remove ducker-ak containers
```
bash tests/docker/ducker-ak down -f
```
* Perform a clean build before running tests
```
REBUILD="t" bash tests/docker/run_tests.sh
```
  * Set the  container runtime (Docker or Podman)
  ```
  CONTAINER_RUNTIME="podman" bash tests/docker/run_tests.sh 
  ```
By default, the test scripts will auto-detect the available container runtime (prioritizing docker over podman). 
You can explicitly set it to `docker` or `podman` using this environment variable.
* Run tests with Kafka in `native` mode
  - To run tests with Kafka in `native` mode, ensure that no ducker nodes are running in JVM mode, then pass `{"kafka_mode": "native"}` to the ducktape globals. Only the dev version runs the native binary. Released versions, as in upgrade and compatibility tests, still run on the JVM.
    ```
    _DUCKTAPE_OPTIONS="--globals '{\"kafka_mode\":\"native\"}'" TC_PATHS="tests/kafkatest/tests/"  bash tests/docker/run_tests.sh
    ```
  - Start ducker nodes with the Kafka native binary.
    ```
    bash tests/docker/ducker-ak up -m native
    ```
  - To run tests with Kafka in `native` mode using `ducker-ak test`(Make sure that the ducker nodes are already up with the Kafka native binary inside them).
    ```
    tests/docker/ducker-ak test tests/kafkatest/tests/client/compression_test.py -- --globals '{\"kafka_mode\":\"native\"}'
    ```
* Debug tests in VS Code:
  - Run test with `--debug` flag (can be before or after file name):
    ```
    tests/docker/ducker-ak up; tests/docker/ducker-ak test tests/kafkatest/tests/core/security_test.py --debug
    ```
  - Test will run in debug mode and wait for a debugger to attach. 
  - Launch VS Code debugger with `"attach"` request - here's an example:
    ```json
    {
    "version": "0.2.0",
    "configurations": [
        {
            "name": "Python: Attach to Ducker",
            "type": "debugpy",
            "request": "attach",
            "connect": {
                "host": "localhost",
                "port": 5678
            },
            "justMyCode": false,
            "pathMappings": [
                {
                    "localRoot": "${workspaceFolder}",
                    "remoteRoot": "."
                }
            ]
        }
      ]
    }
    ```
  - To pass `--debug` flag to ducktape itself, use `--`:
    ```
    tests/docker/ducker-ak test tests/kafkatest/tests/core/security_test.py --debug -- --debug
    ```

* Notes
  - The test scripts create and destroy a network named *ducknet*.
   This network can't be used for any other purpose.
  - The containers are named ducker01, ducker02, etc.
   These nodes can't be used for any other purpose.

* Exposing ports using --expose-ports option of `ducker-ak up` command

    If `--expose-ports` is specified then we will expose those ports to random ephemeral ports
    on the host. The argument can be a single port (like 5005), a port range like (5005-5009)
    or a combination of port/port-range separated by comma (like 2181,9092 or 2181,5005-5008).
    By default, only port 5678 on ducker01 is exposed for debugging.
    
    The exposed port mapping can be seen by executing the `docker ps` or `podman ps` command. The PORTS column
    of the output shows the mapping like this (maps port 33891 on host to port 2182 in container):

    0.0.0.0:33891->2182/tcp

    Behind the scene Docker is setting up a DNAT rule for the mapping and it is visible in
    the DOCKER section of iptables command (`sudo iptables -t nat -L -n`), something like:

    <pre>DNAT       tcp  --  0.0.0.0/0      0.0.0.0/0      tcp       dpt:33882       to:172.22.0.2:9092</pre>

    The exposed port(s) are useful to attach a remote debugger to the process running
    in the container. For example if port 5005 was exposed and is mapped to an ephemeral
    port (say 33891), then a debugger attaching to port 33891 on host will be connecting to
    a debug session started at port 5005 in the container. For example, connect to `ducker02`
    with `tests/docker/ducker-ak ssh ducker02` and run the following commands in the container.

    > $ export KAFKA_OPTS="-agentlib:jdwp=transport=dt_socket,server=y,suspend=y,address=*:5005"
    
    > $ /opt/kafka-dev/bin/kafka-topics.sh --bootstrap-server ducker03:9092 --topic __consumer_offsets --describe

    This will run the TopicCommand to describe the `__consumer_offsets` topic. The java process
    will stop and wait for a debugger to attach as the `suspend=y` option was specified. Now starting
    a debugger on host with host `localhost` and port `33891`
    will attach it to the TopicCommand process running in the container.

Local Quickstart
----------------
This quickstart will help you run the Kafka system tests on your local machine. Note this requires bringing up a cluster of virtual machines on your local computer, which is memory intensive; it currently requires around 18G RAM.
For a tutorial on how to setup and run the Kafka system tests, see
https://cwiki.apache.org/confluence/display/KAFKA/tutorial+-+set+up+and+run+Kafka+system+tests+with+ducktape

* Install Virtual Box from [https://www.virtualbox.org/](https://www.virtualbox.org/) (run `$ vboxmanage --version` to check if it's installed).
* Install Vagrant >= 1.6.4 from [https://www.vagrantup.com/](https://www.vagrantup.com/) (run `vagrant --version` to check if it's installed).
* Install system test dependencies, including ducktape, a command-line tool and library for testing distributed systems. We recommend to use virtual env for system test development

        $ cd kafka/tests
        $ virtualenv -p python3 venv
        $ . ./venv/bin/activate
        $ python3 -m pip install --editable .
        $ cd ..  # back to base kafka directory

* Run the bootstrap script to set up Vagrant for testing

        $ tests/bootstrap-test-env.sh

* Bring up the test cluster

        $ vagrant/vagrant-up.sh
        $ # When using VirtualBox, it also works to run: vagrant up

* Build the desired branch of Kafka

        $ git checkout $BRANCH
        $ ./gradlew systemTestLibs

* Run the system tests using ducktape:

        $ ducktape tests/kafkatest/tests

EC2 Quickstart
--------------
This quickstart will help you run the Kafka system tests on EC2. In this setup, all logic is run
on EC2 and none on your local machine.

There are a lot of steps here, but the basic goals are to create one distinguished EC2 instance that
will be our "test driver", and to set up the security groups and IAM role so that the test driver
can launch and terminate, and run SSH commands on "workers".

As a convention, we'll use "kafkatest" in most names, but you can use whatever name you want.

Preparation
-----------
In these steps, we will create an IAM role which has permission to launch and terminate EC2 instances,
set up a key pair used for SSH access to the test driver and worker machines, and create a security group to allow the test driver and workers to all communicate via TCP.

* [Create an IAM role](https://docs.aws.amazon.com/IAM/latest/UserGuide/id_roles_create_for-service.html). We'll give this role the ability to launch or terminate additional EC2 instances.
 - Create role "kafkatest-master"
 - Trusted entity type: AWS service
 - Use case: EC2
 - Attach policy: AmazonEC2FullAccess (this will allow our test-driver to launch and terminate EC2 instances)

* If you haven't already, [set up a key pair to use for SSH access](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/ec2-key-pairs.html). For the purpose
of this quickstart, let's say the key pair name is kafkatest, and you've saved the private key in kafkatest.pem

* Next, create an EC2 security group called "kafkatest".
 - After creating the group, inbound rules: allow SSH on port 22 from your public IP address; also, allow access on all TCP traffic (0-65535) from other instances in the kafkatest group.

Create the Test Driver
----------------------
* Launch a new test driver instance
 - OS: Ubuntu Server is recommended
 - Instance type: t2.medium is easily enough since this instance is just a driver
 - Instance details: Most defaults are fine.
 - IAM instance profile -> kafkatest-master
 - Tagging the instance with a useful name is recommended.
 - Security group -> 'kafkatest'


* Once the instance is running, upload the SSH private key to your test driver:

        $ scp -i /path/to/kafkatest.pem \
            /path/to/kafkatest.pem ubuntu@public.hostname.amazonaws.com:kafkatest.pem

* Grab the public hostname/IP (available for example by navigating to your EC2 dashboard and viewing running instances) of your test driver and SSH into it:

        $ ssh -i /path/to/kafkatest.pem ubuntu@public.hostname.amazonaws.com

Set Up the Test Driver
----------------------
The following steps assume you have connected to the test driver instance via SSH.

* Update the system and install Git, JDK 17 and the Python packages needed for ducktape.

        $ sudo apt-get update && sudo apt-get -y upgrade && sudo apt-get install -y git openjdk-17-jdk-headless python3-pip python3-venv

* Install ducktape in a virtual environment to avoid conflicts with system packages.

        $ python3 -m venv venv
        $ source venv/bin/activate
        $ python3 -m pip install ducktape==0.17.0

* Get Kafka:

        $ git clone https://github.com/apache/kafka.git kafka

* Update your AWS credentials:

        if IMDS_TOKEN=$(curl -fsS -X PUT "http://169.254.169.254/latest/api/token" -H "X-aws-ec2-metadata-token-ttl-seconds: 60"); then
            export AWS_IAM_ROLE=$(curl -fsS -H "X-aws-ec2-metadata-token: $IMDS_TOKEN" http://169.254.169.254/latest/meta-data/iam/info | grep InstanceProfileArn | cut -d '"' -f 4 | cut -d '/' -f 2)
            export AWS_ACCESS_KEY=$(curl -fsS -H "X-aws-ec2-metadata-token: $IMDS_TOKEN" http://169.254.169.254/latest/meta-data/iam/security-credentials/$AWS_IAM_ROLE | grep AccessKeyId | awk -F\" '{ print $4 }')
            export AWS_SECRET_KEY=$(curl -fsS -H "X-aws-ec2-metadata-token: $IMDS_TOKEN" http://169.254.169.254/latest/meta-data/iam/security-credentials/$AWS_IAM_ROLE | grep SecretAccessKey | awk -F\" '{ print $4 }')
            export AWS_SESSION_TOKEN=$(curl -fsS -H "X-aws-ec2-metadata-token: $IMDS_TOKEN" http://169.254.169.254/latest/meta-data/iam/security-credentials/$AWS_IAM_ROLE | grep Token | awk -F\" '{ print $4 }')
        fi

* Install some dependencies:

        $ cd kafka
        $ ./vagrant/aws/aws-init.sh
        $ . ~/.bashrc

* An example Vagrantfile.local has been created by aws-init.sh which looks something like:

        # Vagrantfile.local
        ec2_instance_type = "..." # Pick something appropriate for your
                                  # test. Note that the default m3.medium has
                                  # a small disk.
        ec2_spot_max_price = "0.123"  # On-demand price for instance type
        enable_hostmanager = false
        num_zookeepers = 0
        num_brokers = 0
        num_workers = 9 # some tests need up to 12 nodes
        ec2_keypair_name = 'kafkatest'
        ec2_keypair_file = '/home/ubuntu/kafkatest.pem'
        ec2_security_groups = ['kafkatest']
        ec2_region = 'us-west-2'
        ec2_ami = "ami-29ebb519"

* Build Kafka:

        # Workers get a copy of this repository when they start.
        $ ./gradlew systemTestLibs

* Start up the instances:

        # This will bring up worker machines in small parallel batches
        $ vagrant/vagrant-up.sh --aws

* Now you should be able to run tests:

        $ cd kafka/tests
        $ ducktape kafkatest/tests

* Update Worker VM

If you change code in a branch on your driver VM, you need to update your worker VM to pick up this change:

        $ ./gradlew systemTestLibs # Rebuild to include your change; vagrant rsync only copies files, it does not compile
        $ vagrant rsync

* To halt your workers without destroying persistent state, run `vagrant halt`. Run `vagrant destroy -f` to destroy all traces of your workers.

Unit Tests
----------
The system tests have unit tests too. They cover some of the helper code in the python `kafkatest` module, such as `kafkatest.version` and `kafkatest.directory_layout`.

Where are the unit tests?
* The kafkatest unit tests are located under kafka/tests/unit

How do I run the unit tests?
```bash
$ cd kafka/tests # The base system test directory
$ python3 setup.py test
```

How can I add a unit test?
* Follow the naming conventions - module name starts with "check_", class name begins with "Check", test method name begins with "check_"
* These naming conventions are defined in "setup.cfg". We use "check" to distinguish unit tests from system tests, which use "test" in the various names.

