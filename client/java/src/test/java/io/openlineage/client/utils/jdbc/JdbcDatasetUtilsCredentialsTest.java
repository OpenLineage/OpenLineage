/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.client.utils.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import io.openlineage.client.utils.DatasetIdentifier;
import java.util.Properties;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Connection parameters, and the credentials among them, never end up in a dataset identifier. */
class JdbcDatasetUtilsCredentialsTest {

  @ParameterizedTest
  @ValueSource(
      strings = {
        // NetSuite SuiteAnalytics Connect
        "jdbc:ns://acct.connect.api.netsuite.com:1708;ServerDataSource=NetSuite2.com;Encrypted=1;"
            + "CustomProperties=(AccountID=acct;RoleID=3;OAuth2Token=SECRET)",
        // Databricks and Spark (Simba)
        "jdbc:databricks://adb-1.azuredatabricks.net:443/default;transportMode=http;ssl=1;"
            + "httpPath=/sql/1.0/warehouses/abc;AuthMech=3;UID=token;PWD=SECRET",
        "jdbc:databricks://adb-1.azuredatabricks.net:443;httpPath=/sql/1.0/warehouses/abc;"
            + "AuthMech=11;Auth_Flow=0;Auth_AccessToken=SECRET",
        "jdbc:spark://adb-1.azuredatabricks.net:443/default;transportMode=http;ssl=1;"
            + "httpPath=sql/x;AuthMech=3;UID=token;PWD=SECRET",
        // Impala, Hive, Informix, Db2
        "jdbc:impala://host:21050/default;AuthMech=3;UID=u;PWD=SECRET",
        "jdbc:hive2://host:10000/default;principal=hive/_HOST@REALM;ssl=true;"
            + "sslTrustStorePassword=SECRET",
        "jdbc:informix-sqli://host:9088/db:INFORMIXSERVER=srv;user=u;password=SECRET",
        "jdbc:db2://host:50000/DB:user=u;password=SECRET;currentSchema=S;",
        "jdbc:db2://host:50000/DB:currentSchema=S;apiKey=SECRET;",
        // Redshift IAM
        "jdbc:redshift:iam://cluster.abc.us-east-1.redshift.amazonaws.com:5439/dev;"
            + "AccessKeyID=AKIA;SecretAccessKey=SECRET",
        // Athena (Simba v2 and v3)
        "jdbc:awsathena://AwsRegion=us-east-1;S3OutputLocation=s3://bkt/out;User=AKIA;"
            + "Password=SECRET;SessionToken=SECRET",
        "jdbc:athena://Region=us-east-1;OutputLocation=s3://bkt/out;AccessKeyId=AKIA;"
            + "SecretAccessKey=SECRET;SessionToken=SECRET",
        "jdbc:awsathena://athena.us-east-1.amazonaws.com:443;S3OutputLocation=s3://bkt/out;"
            + "SessionToken=SECRET",
        // Dremio, Cloud Spanner
        "jdbc:dremio:direct=dremio-host:31010;schema=space;token=SECRET",
        "jdbc:cloudspanner:/projects/my-proj/instances/my-inst/databases/my-db;oauthToken=SECRET",
        // Simba BigQuery
        "jdbc:bigquery://https://www.googleapis.com/bigquery/v2:443;ProjectId=my-proj;"
            + "OAuthType=0;OAuthServiceAcctEmail=sa@x.iam;OAuthPvtKey=SECRET",
        // CData-style drivers, including a secret as the first parameter
        "jdbc:salesforce:User=u@corp.com;Password=SECRET;SecurityToken=SECRET;",
        "jdbc:netsuite:AccountId=1234567;OAuthAccessToken=SECRET;OAuthAccessTokenSecret=SECRET;",
        "jdbc:netsuite:OAuthAccessToken=SECRET;AccountId=1234567;",
        // Unknown driver with a secret as a colon-separated parameter
        "jdbc:unknown://hostname:token=SECRET;applicationName=MyApp",
        // Values with delimiters
        "jdbc:unknown://host:token=my(SECRET)pass",
        "jdbc:salesforce:OAuthToken=abc,SECRET",
        "jdbc:mysql://host:token=my(SECRET)",
        // Values with newlines
        "jdbc:unknown:Password=first\nSECRET",
        "jdbc:unknown://host?token=first\nSECRET",
        "jdbc:salesforce:User=u;OAuthPvtKey=-----BEGIN PRIVATE KEY-----\nSECRET\n"
            + "-----END PRIVATE KEY-----"
      })
  void testNoConnectionParametersInDatasetIdentifier(String jdbcUrl) {
    DatasetIdentifier identifier =
        JdbcDatasetUtils.getDatasetIdentifier(jdbcUrl, "schema.table1", new Properties());

    assertThat(identifier.getNamespace()).doesNotContainIgnoringCase("secret");
    assertThat(identifier.getNamespace()).doesNotContain(";", "=");
    assertThat(identifier.getName()).doesNotContainIgnoringCase("secret");
    assertThat(identifier.getName()).doesNotContain(";", "=");
  }
}
