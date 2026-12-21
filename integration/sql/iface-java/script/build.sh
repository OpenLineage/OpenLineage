#!/bin/bash

# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0

set -e

RED='\033[0;31m'
GREEN='\033[0;32m'
NC='\033[0m'

BASEDIR=$(dirname "${BASH_SOURCE[0]}")
ROOT=$BASEDIR/..
RESOURCES=$ROOT/src/main/resources/io/openlineage/sql
SCRIPTS=$ROOT/script

if [[ -d $ROOT/../target/release ]]; then
  LIBS=$ROOT/..
elif [[ -d ~/openlineage/integration/sql ]]; then
  LIBS="$HOME/openlineage/integration/sql"
fi

mkdir -p "$RESOURCES"

echo "$LIBS"
ls -halt "$LIBS"/target/release

# Native lib should be compiled at this point by compile.sh
if [[ -f "$LIBS/target/release/libopenlineage_sql_java_x86_64.so" ]]; then
    cp "$LIBS"/target/release/libopenlineage_sql_java_x86_64.so "$RESOURCES"
fi
if [[ -f "$LIBS/target/release/libopenlineage_sql_java_aarch64.so" ]]; then
    cp "$LIBS"/target/release/libopenlineage_sql_java_aarch64.so "$RESOURCES"
fi
if [[ -f "$LIBS/target/release/libopenlineage_sql_java.dylib" ]]; then
    cp "$LIBS"/target/release/libopenlineage_sql_java.dylib "$RESOURCES"
fi
if [[ -f "$LIBS/target/release/libopenlineage_sql_java_arm64.dylib" ]]; then
    cp "$LIBS"/target/release/libopenlineage_sql_java_arm64.dylib "$RESOURCES"
fi

ls -halt "$RESOURCES"

# Never package a debug build: it is several times slower and overflows the thread
# stack, killing the JVM, on much smaller queries. Rust's standard library only
# contains this message when debug assertions are enabled.
for lib in "$RESOURCES"/libopenlineage_sql_java*; do
    if LC_ALL=C grep -aqF "unsafe precondition(s) violated" "$lib"; then
        printf "\n%b%s is a debug build, compile it with --release%b\n" "$RED" "$lib" "$NC"
        exit 1
    fi
done

# Let's generate this header every run so that it is always
# up to date.
"$ROOT"/gradlew clean getDependencies
./"$SCRIPTS"/generate_jni_header.sh

if [[ -n "${GPG_SIGNING_KEY}" ]]; then
    ORG_GRADLE_PROJECT_signingKey=$(echo "$GPG_SIGNING_KEY" | base64 -d)
    export ORG_GRADLE_PROJECT_signingKey
    export RELEASE_PASSWORD="$MAVEN_CENTRAL_TOKEN_PASSWORD"
    export RELEASE_USERNAME="$MAVEN_CENTRAL_TOKEN_USERNAME"
fi

printf "\n------ Running gradle tests ------\n"
"$ROOT"/gradlew test
printf "\n------ Gradle tests passed ------\n"

# Install to maven
"$ROOT"/gradlew -x javadoc publishToMavenLocal

# Package into jar
"$ROOT"/gradlew shadowJar

# Run a simple integration test
printf "\n------ Running smoke test ------\n"
EXPECTED="{\"inTables\": [\"table1\"], \"outTables\": [], \"columnLineage\": [], \"errors\": []}"
OUTPUT=$(./src/test/integration/run_test.sh "SELECT * FROM table1;")
if [ "$OUTPUT" = "$EXPECTED" ]; then
    printf "\n%sSmoke Test Passed!%s\n" "$GREEN" "$NC"
else
    printf "\n%sSmoke Test Failed!%s\n" "$RED" "$NC"
    printf "Expected %s\n Got %s" "$EXPECTED" "$OUTPUT"
    exit 1
fi

