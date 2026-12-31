#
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
#

"""
Utility for creating release candidates and promoting release candidates to a final release.

Usage: release.py [subcommand]

release.py stage

  Builds and stages an RC for a release.

  The utility is interactive; you will be prompted for basic release information and guided through the process.

  This utility assumes you already have local a kafka git folder and that you
  have added remotes corresponding to both:
  (i) the github apache kafka mirror and
  (ii) the apache kafka git repo.

release.py stage-docs [kafka-site-path]

  Builds the documentation and stages it into an instance of the Kafka website repository.

  This is meant to automate the integration between the main Kafka website repository (https://github.com/apache/kafka-site)
  and the versioned documentation maintained in the main Kafka repository. This is useful both for local testing and
  development of docs (follow the instructions here: https://cwiki.apache.org/confluence/display/KAFKA/Setup+Kafka+Website+on+Local+Apache+Server)
  as well as for committers to deploy docs (run this script, then validate, commit, and push to kafka-site).

  With no arguments this script assumes you have the Kafka repository and kafka-site repository checked out side-by-side, but
  you can specify a full path to the kafka-site repository if this is not the case.

release.py blog [kafka-site-path]

  Generates a skeleton of the release announcement blog post and adds the release to the downloads page of the
  kafka-site repository. The release manager is expected to fill in the TODO markers in the generated blog post.

  With no arguments this script assumes you have the Kafka repository and kafka-site repository checked out side-by-side.

release.py release-email

  Generates the email content/template for sending release announcement email.

"""

import datetime
import os
import re
import subprocess
import sys
import time

from runtime import (
    append_fail_hook,
    cmd,
    confirm,
    confirm_or_fail,
    execute,
    fail,
    prompt,
    repo_dir,
)
import contributors
import git
import gh_actions
import gpg
import notes
import preferences
import svn
import templates
import textfiles

from svn import SVN_DEV_URL


def get_jdk(version):
    """
    Get settings for the specified JDK version.
    """
    msg = f"Enter the path for JAVA_HOME for a JDK{version} compiler (blank to use default JAVA_HOME): "
    key = f"jdk{version}"
    jdk_java_home = preferences.get(key, lambda: prompt(msg))
    jdk_env = dict(os.environ)
    if jdk_java_home.strip(): jdk_env["JAVA_HOME"] = jdk_java_home
    else: jdk_java_home = jdk_env["JAVA_HOME"]
    java_version = execute(f"{jdk_java_home}/bin/java -version", env=jdk_env)
    if (version == 8 and "1.8.0" not in java_version) or \
       (f"{version}.0" not in java_version and f'"{version}"' not in java_version):
        preferences.unset(key)
        fail(f"JDK {version} is required")
    return jdk_env


def docs_version(version):
    """
    Detects the major/minor version and converts it to the format used for docs on the website, e.g. gets 0.10.2.0-SNAPSHOT
    from gradle.properties and converts it to 0102
    """
    version_parts = version.strip().split(".")
    # 1.0+ will only have 3 version components as opposed to pre-1.0 that had 4
    major_minor = version_parts[0:3] if version_parts[0] == "0" else version_parts[0:2]
    return ''.join(major_minor)


def detect_docs_release_version(version):
    """
    Detects the version from gradle.properties and converts it to a release version number that should be valid for the
    current release branch. For example, 0.10.2.0-SNAPSHOT would remain 0.10.2.0-SNAPSHOT (because no release has been
    made on that branch yet); 0.10.2.1-SNAPSHOT would be converted to 0.10.2.0 because 0.10.2.1 is still in development
    but 0.10.2.0 should have already been released. Regular version numbers (e.g. as encountered on a release branch)
    will remain the same.
    """
    version_parts = version.strip().split(".")
    if "-SNAPSHOT" in version_parts[-1]:
        bugfix = int(version_parts[-1].split("-")[0])
        if bugfix > 0:
            version_parts[-1] = str(bugfix - 1)
    return ".".join(version_parts)


def kafka_site_repo_path_arg():
    """
    The kafka-site repository path given on the command line, defaulting to a kafka-site folder next to this repository.
    """
    kafka_site_repo_path = sys.argv[2] if len(sys.argv) > 2 else os.path.join(repo_dir, "..", "kafka-site")
    if not os.path.exists(kafka_site_repo_path) or not os.path.exists(os.path.join(kafka_site_repo_path, "hugo.yaml")):
        fail(f"{kafka_site_repo_path} doesn't exist or does not appear to be the kafka-site repository")
    return kafka_site_repo_path


def command_stage_docs():
    kafka_site_repo_path = kafka_site_repo_path_arg()

    jdk25_env = get_jdk(25)

    # We explicitly override the version of the project that we normally get from gradle.properties since we want to be
    # able to run this from a release branch where we made some updates, but the build would show an incorrect SNAPSHOT
    # version due to already having bumped the bugfix version number.
    gradle_version_override = detect_docs_release_version(project_version)

    cmd("Building docs",f"./gradlew -Pversion={gradle_version_override} clean siteDocsTar", cwd=repo_dir, env=jdk25_env,)
    # Disable parallel execution for aggregatedJavadoc due to Gradle 9 issues
    cmd("Building docs", f"./gradlew -Pversion={gradle_version_override} aggregatedJavadoc --no-parallel", cwd=repo_dir, env=jdk25_env,)

    docs_tar = os.path.join(repo_dir, "core", "build", "distributions", f"kafka_2.13-{gradle_version_override}-site-docs.tgz")

    # Hugo layout: markdown/content pages live under content/en/<version>,
    # javadoc and other static assets live under static/<version>
    docs_slot = docs_version(project_version)
    content_docs_path = os.path.join(kafka_site_repo_path, "content", "en", docs_slot)
    static_docs_path = os.path.join(kafka_site_repo_path, "static", docs_slot)
    if not os.path.exists(content_docs_path):
        os.makedirs(content_docs_path, 0o755)
    if not os.path.exists(static_docs_path):
        os.makedirs(static_docs_path, 0o755)

    # The contents of the docs jar are site-docs/<docs dir>. We need to get rid of the site-docs prefix and dump everything
    # inside it into the docs version subdirectory in the kafka-site repo
    cmd("Extracting site-docs", f"tar xf {docs_tar} --strip-components 1", cwd=content_docs_path)

    # Images come bundled in the tar, but belong under static/<version>, not
    # content/en/<version>. Move them out after extraction.
    content_images_path = os.path.join(content_docs_path, "images")
    if os.path.exists(content_images_path):
        static_images_path = os.path.join(static_docs_path, "images")
        cmd("Moving images to static assets", f"mkdir -p {static_images_path} && cp -R {content_images_path}/. {static_images_path} && rm -rf {content_images_path}", shell=True)

    # LICENSE and NOTICE sit at the root of the site-docs tar and get dumped into
    # content/en/<version> by the extract above, but they are not docs content and
    # do not belong in the kafka-site content tree. Drop them after extraction.
    for stray_file in ("LICENSE", "NOTICE"):
        stray_path = os.path.join(content_docs_path, stray_file)
        if os.path.exists(stray_path):
            cmd(f"Removing stray {stray_file}", f"rm -f {stray_path}")

    javadocs_src_dir = os.path.join(repo_dir, "build", "docs", "javadoc")

    cmd("Copying javadocs", f"cp -R {javadocs_src_dir} {static_docs_path}")

    sys.exit(0)


def validate_release_version_parts(version):
    try:
        version_parts = version.split(".")
        if len(version_parts) != 3:
            fail("Invalid release version, should have 3 version number components")
        # Validate each part is a number
        [int(x) for x in version_parts]
    except ValueError:
        fail("Invalid release version, should be a dotted version number")


def get_release_version_parts(version):
    validate_release_version_parts(version)
    return version.split(".")


def validate_release_num(version):
    if version not in git.tags():
        fail("The specified version is not a valid release version number")
    validate_release_version_parts(version)


def version_key(version):
    return [int(x) for x in version.split(".")]


def release_tags():
    release_tag_pattern = re.compile("^[0-9]+\\.[0-9]+\\.[0-9]+$")
    return sorted([t for t in git.tags() if re.match(release_tag_pattern, t)], key=version_key)


def get_previous_release(version, tags):
    """
    The release that the given release is compared with, i.e. the latest release before it in the sorted tags.
    For a minor or major release (X.Y.0), bugfix releases are ignored (e.g. 4.4.1 -> 4.4.0, 4.4.0 -> 4.3.0, 4.0.0 -> 3.9.0).
    Returns None if no such release exists.
    """
    if version.endswith(".0"):
        # minor or major release: ignore bugfix releases
        tags = [t for t in tags if t.endswith(".0")]
    earlier_tags = [t for t in tags if version_key(t) < version_key(version)]
    return earlier_tags[-1] if earlier_tags else None


def prompt_current_and_previous_release():
    tags = release_tags()
    release_version_num = tags[-1]
    if not confirm(f"Is the current release {release_version_num}?"):
        release_version_num = prompt("What is the current release version:")
        validate_release_num(release_version_num)
    previous_release_version_num = get_previous_release(release_version_num, tags)
    if previous_release_version_num is None or not confirm(f"Is the previous release {previous_release_version_num}?"):
        previous_release_version_num = prompt("What is the previous release version:")
        validate_release_num(previous_release_version_num)
    if version_key(release_version_num) < version_key(previous_release_version_num):
        fail("Current release version number can't be less than previous release version number")
    return release_version_num, previous_release_version_num


def command_release_announcement_email():
    release_version_num, previous_release_version_num = prompt_current_and_previous_release()
    people, _ = contributors.of_release(previous_release_version_num, release_version_num, report=print)
    release_announcement_email = templates.release_announcement_email(release_version_num, people)
    print(templates.release_announcement_email_instructions(release_announcement_email))
    sys.exit(0)


def command_release_blog():
    kafka_site_repo_path = kafka_site_repo_path_arg()
    release_version_num, previous_release_version_num = prompt_current_and_previous_release()
    blog_path = os.path.join(kafka_site_repo_path, "content", "en", "blog", "releases", f"ak-{release_version_num}.md")
    if os.path.exists(blog_path):
        fail(f"The release blog post {blog_path} already exists. Remove it first to regenerate the skeleton.")
    downloads_path = os.path.join(kafka_site_repo_path, "content", "en", "community", "downloads.md")
    downloads = textfiles.read(downloads_path)
    if re.search(f"^### {re.escape(release_version_num)}$", downloads, re.MULTILINE):
        fail(f"The downloads page {downloads_path} already has a section for {release_version_num}. Remove it first to regenerate the section.")
    author = preferences.get('blog_author', lambda: prompt("Enter your name as it should appear as the blog author: "))
    today = datetime.date.today()
    release_date_str = prompt(f"Enter the release date (YYYY-MM-DD, blank for today {today}): ") or today.isoformat()
    try:
        release_date = datetime.datetime.strptime(release_date_str, "%Y-%m-%d").date()
    except ValueError:
        fail(f"Invalid release date: {release_date_str}, expected YYYY-MM-DD")

    num_commits = git.commit_count(previous_release_version_num, release_version_num)
    people, ais = contributors.of_release(previous_release_version_num, release_version_num, report=print)

    # prepare the update of downloads.md
    downloads_section = templates.downloads_section(release_version_num, previous_release_version_num, release_date) + "\n"
    # the supported releases section ends at the next "## " heading or at the end of the file
    supported_releases = re.search("^## Supported releases\\n+(.*?)(?=^## |\\Z)", downloads, re.MULTILINE | re.DOTALL)
    if supported_releases is None:
        fail(f"Could not find the 'Supported releases' heading in {downloads_path}")
    section_start, section_end = supported_releases.span(1)
    # insert before the first release with a lower version in the section, or at the end of the section
    insert_at = section_end
    for heading in re.compile("^### ([0-9]+\\.[0-9]+\\.[0-9]+)$", re.MULTILINE).finditer(downloads, section_start, section_end):
        if version_key(heading.group(1)) < version_key(release_version_num):
            insert_at = heading.start()
            break
    downloads = downloads[:insert_at] + downloads_section + downloads[insert_at:]

    # write release blog
    textfiles.write(blog_path, templates.release_blog_post(release_version_num, previous_release_version_num, release_date, author, num_commits, people, ais))
    print(f"Wrote the release announcement blog post skeleton to: {blog_path}")

    # update downloads.md
    textfiles.write(downloads_path, downloads)
    print(f"Updated the downloads page: {downloads_path}")
    sys.exit(0)

project_version = textfiles.prop(os.path.join(repo_dir, "gradle.properties"), 'version')
release_version = project_version.replace('-SNAPSHOT', '')
release_version_parts = get_release_version_parts(release_version)
dev_branch = '.'.join(release_version_parts[:2])
docs_release_version = docs_version(release_version)

# Dispatch to subcommand
subcommand = sys.argv[1] if len(sys.argv) > 1 else None
if subcommand == 'stage-docs':
    command_stage_docs()
elif subcommand == 'release-email':
    command_release_announcement_email()
elif subcommand == 'blog':
    command_release_blog()
elif not (subcommand is None or subcommand == 'stage'):
    fail(f"Unknown subcommand: {subcommand}")
# else -> default subcommand stage


## Default 'stage' subcommand implementation isn't isolated to its own function yet for historical reasons


def trigger_docker_workflows(rc_tag, release_version, dev_branch):
    """
    Trigger Docker image build/test and RC release workflows via GitHub Actions API.
    Prompts the user for confirmation before each step.
    """
    print("\n=== Docker Image Workflows ===")
    if gh_actions.DRY_RUN:
        print("NOTE: GITHUB_DRY_RUN is enabled. No actual API calls will be made.")
    if gh_actions.GITHUB_REPO != "apache/kafka":
        print(f"NOTE: Using custom repository: {gh_actions.GITHUB_REPO}")
    if not confirm("Trigger Docker image build workflows via GitHub Actions?"):
        print("Skipping Docker image workflows.")
        return

    def get_github_token():
        print(templates.github_token_instructions())
        return prompt("Enter your GitHub personal access token: ")
    github_token = preferences.get('github_token', get_github_token)
    kafka_url = f"https://dist.apache.org/repos/dist/dev/kafka/{rc_tag}/kafka_2.13-{release_version}.tgz"

    # Step 1: Trigger build/test workflows and loop until CVE-free
    while True:
        print("\nStep 1/2: Triggering Docker Build Test workflows for JVM and native images...")
        for image_type in ["jvm", "native"]:
            gh_actions.trigger_docker_build_test(github_token, dev_branch, image_type, kafka_url)
        print(f"\nReview build results and CVE scan reports at:")
        print(f"  https://github.com/{gh_actions.GITHUB_REPO}/actions/workflows/docker_build_and_test.yml")
        print("Both JVM and native builds should succeed with no CRITICAL or HIGH CVEs.")
        print("If CVEs are found, update docker/jvm/Dockerfile or docker/native/Dockerfile and answer 'n' below to retry.")
        if confirm("Have the builds passed with no CVEs?"):
            break

    # Step 2: Push RC images to DockerHub
    print("\nStep 2/2: Triggering Docker RC Release workflows for JVM and native images...")
    for image_type in ["jvm", "native"]:
        docker_image_name = "apache/kafka-native" if image_type == "native" else "apache/kafka"
        rc_docker_image = f"{docker_image_name}:{rc_tag}"
        gh_actions.trigger_docker_rc_release(github_token, dev_branch, image_type, rc_docker_image, kafka_url)

    print(f"\nMonitor all Docker workflow runs at: https://github.com/{gh_actions.GITHUB_REPO}/actions")


def verify_gpg_key():
    if not gpg.key_exists(gpg_key_id):
        fail(f"GPG key {gpg_key_id} not found")
    if not gpg.valid_passphrase(gpg_key_id, gpg_passphrase):
        fail(f"GPG passphrase not valid for key {gpg_key_id}")


preferences.once("verify_requirements", lambda: confirm_or_fail(templates.requirements_instructions(preferences.FILE, preferences.as_json())))
global_gradle_props = os.path.expanduser("~/.gradle/gradle.properties")
gpg_key_id = textfiles.prop(global_gradle_props, "signing.keyId")
gpg_passphrase = textfiles.prop(global_gradle_props, "signing.password")
gpg_key_pass_id = gpg.key_pass_id(gpg_key_id, gpg_passphrase)
preferences.once(f"verify_gpg_key_{gpg_key_pass_id}", verify_gpg_key)

apache_id = preferences.get('apache_id', lambda: prompt("Please enter your apache-id: "))
jdk25_env = get_jdk(25)


def verify_prerequisites():
    print("Begin to check if you have met all the pre-requisites for the release process")
    def prereq(name, soft_check):
        try:
            result = soft_check()
            if not result:
                fail(f"Pre-requisite not met: {name}")
            else:
                print(f"Pre-requisite met: {name}")
        except Exception as e:
            fail(f"Pre-requisite not met: {name}. Error: {e}")
    prereq('Apache Maven CLI (mvn) in PATH', lambda: "Apache Maven" in execute("mvn -v"))
    prereq("svn CLI in PATH", lambda: "svn" in execute("svn --version"))
    prereq("Verifying that you have no unstaged git changes", lambda: git.ensure_no_unstaged_changes())
    prereq("Verifying that you have no staged git changes", lambda: git.ensure_no_staged_changes())
    return True


preferences.once(f"verify_prerequisites", verify_prerequisites)

# Validate that the release doesn't already exist
git.fetch_tags()
if release_version in git.tags():
    fail(f"Version {release_version} has already been tagged and released.")

rc = prompt(f"Release version {release_version} candidate number: ")
if not rc:
    fail("Need a release candidate number.")
try:
    int(rc)
except ValueError:
    fail(f"Invalid release candidate number: {rc}")
rc_tag = release_version + '-rc' + rc

# Validate Jira and prepare the notes before creating or changing release refs.
print("Checking Jira issues and preparing release notes")
try:
    release_notes_html = notes.generate(release_version)
except Exception as e:
    fail(f"Failed to generate release notes: {e}")

starting_branch = git.current_branch()
def delete_gitrefs():
    try:
        git.reset_hard_head()
        git.switch_branch(starting_branch)
        git.delete_branch(release_version)
        git.delete_tag(rc_tag)
    except subprocess.CalledProcessError:
        print("Failed when trying to clean up git references added by this script. You may need to clean up branches/tags yourself before retrying.")
        print("Expected git branch: " + release_version)
        print("Expected git tag: " + rc_tag)

git.create_branch(release_version, f"{git.push_remote_name}/{dev_branch}")
append_fail_hook("Delete gitrefs", delete_gitrefs)
cmd("Updating version numbers", f"./gradlew updateVersion -PnewVersion={release_version}", cwd=repo_dir)
git.commit(f"Bump version to {release_version}")
git.create_tag(rc_tag)
git.switch_branch(starting_branch)
git.merge_ref(rc_tag)

# Note that we don't use tempfile here because mkdtemp causes problems with being able to determine the absolute path to a file.
# Instead we rely on a fixed path
work_dir = os.path.join(repo_dir, ".release_work_dir")
clean_up_work_dir = lambda: cmd("Cleaning up work directory", f"rm -rf {work_dir}")
if os.path.exists(work_dir):
    clean_up_work_dir()
os.makedirs(work_dir)
append_fail_hook("Clean up work dir", clean_up_work_dir)
print("Temporary build working directory:", work_dir)
kafka_dir = os.path.join(work_dir, 'kafka')
artifact_name = "kafka-" + rc_tag
cmd("Creating staging area for release artifacts", "mkdir " + artifact_name, cwd=work_dir)
artifacts_dir = os.path.join(work_dir, artifact_name)
git.clone(repo_dir, 'kafka', cwd=work_dir)
git.create_branch(release_version, rc_tag, cwd=kafka_dir)
current_year = datetime.datetime.now().year
cmd("Verifying the correct year in NOTICE", f"grep {current_year} NOTICE", cwd=kafka_dir)
svn.checkout_svn_dev(work_dir)

release_notes_path = os.path.join(artifacts_dir, "RELEASE_NOTES.html")
try:
    textfiles.write(release_notes_path, release_notes_html)
except Exception as e:
    fail(f"Failed to write release notes: {e}")


git.targz(rc_tag, f"kafka-{release_version}-src/", f"{artifacts_dir}/kafka-{release_version}-src.tgz")
cmd("Building artifacts", "./gradlew clean && ./gradlew releaseTarGz -PscalaVersion=2.13", cwd=kafka_dir, env=jdk25_env, shell=True)
cmd("Copying artifacts", f"cp {kafka_dir}/core/build/distributions/* {artifacts_dir}", shell=True)
cmd("Building docs", "./gradlew clean aggregatedJavadoc --no-parallel", cwd=kafka_dir, env=jdk25_env)
cmd("Copying docs", f"cp -R {kafka_dir}/build/docs/javadoc {artifacts_dir}")

for filename in os.listdir(artifacts_dir):
    full_path = os.path.join(artifacts_dir, filename)
    if not os.path.isfile(full_path):
        continue
    sig_full_path = full_path + ".asc"
    gpg.sign(gpg_key_id, gpg_passphrase, full_path, sig_full_path)
    gpg.verify(full_path, sig_full_path)
    # Note that for verification, we need to make sure only the filename is used with --print-md because the command line
    # argument for the file is included in the output and verification uses a simple diff that will break if an absolute path
    # is used.
    dir, fname = os.path.split(full_path)
    cmd(f"Generating SHA512 for {full_path}", f"gpg --print-md sha512 {fname} > {fname}.sha512", shell=True, cwd=dir)

cmd("Listing artifacts to be uploaded:", f"ls -R {artifacts_dir}")
cmd("Zipping artifacts", f"tar -czf {artifact_name}.tar.gz {artifact_name}", cwd=work_dir)

confirm_or_fail(f"Going to check in artifacts to svn under {SVN_DEV_URL}/{rc_tag}. OK?")
svn.commit_artifacts(rc_tag, artifacts_dir, work_dir)

confirm_or_fail("Going to build and upload mvn artifacts based on these settings:\n" + textfiles.read(global_gradle_props) + '\nOK?')
cmd("Building and uploading archives", "./gradlew publish -PscalaVersion=2.13 --no-parallel", cwd=kafka_dir, env=jdk25_env, shell=True)
# Publishes the KIP-1265 plugin artifacts to the same Nexus staging repo. The api-checker
# tree is a separate Gradle build (composite/included) so the root :publish task does not
# descend into it. The four coordinates uploaded here are:
#   org.apache.kafka:kafka-api-checker-core                        (shared scanner/reporter jar)
#   org.apache.kafka:kafka-internal-api-checker-gradle-plugin      (Gradle plugin impl jar)
#   org.apache.kafka.internal-api-checker:org.apache.kafka.internal-api-checker.gradle.plugin
#                                                                  (Gradle plugin marker)
#   org.apache.kafka:kafka-internal-api-checker-maven-plugin       (Maven plugin)
# The companion `public-api-checker` plugin stays registered in the included build so it can
# be applied to Kafka's own subprojects, but its marker publication is disabled in
# api-checker/gradle-plugins/build.gradle — only the internal-api-checker is shipped.
# The version is read from the root gradle.properties — release.py has already bumped it
# via `updateVersion` above — and the included build's allprojects block picks it up
# automatically. The api-checker tree is pure Java with no Scala dependencies, so the
# scalaVersion flag isn't passed. Publish credentials come from ~/.gradle/gradle.properties
# (mavenUrl / mavenUsername / mavenPassword).
cmd("Building and uploading archives",
    "./gradlew :api-checker:core:publish :api-checker:gradle-plugins:publish :api-checker:maven-plugin:publish --no-parallel",
    cwd=kafka_dir, env=jdk25_env, shell=True)
cmd("Building and uploading archives", "mvn deploy -Pgpg-signing", cwd=os.path.join(kafka_dir, "streams/quickstart"), env=jdk25_env, shell=True)

# TODO: Many of these suggested validation steps could be automated
# and would help pre-validate a lot of the stuff voters test
print(templates.sanity_check_instructions(release_version, rc_tag))
confirm_or_fail("Have you sufficiently verified the release artifacts?")

# TODO: Can we close the staging repository via a REST API since we
# already need to collect credentials for this repo?
print(templates.deploy_instructions())
confirm_or_fail("Have you successfully deployed the artifacts?")
confirm_or_fail(f"Ok to push RC tag {rc_tag}?")
git.push_ref(rc_tag)
git.push_ref(starting_branch)

trigger_docker_workflows(rc_tag, release_version, dev_branch)

# Move back to starting branch and clean out the temporary release branch (e.g. 1.0.0) we used to generate everything
git.reset_hard_head()
git.switch_branch(starting_branch)
git.delete_branch(release_version)

rc_vote_email_text = templates.rc_vote_email_text(release_version, rc, rc_tag, dev_branch, docs_release_version)
print(templates.rc_email_instructions(rc_vote_email_text))
