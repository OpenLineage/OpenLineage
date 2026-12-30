# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0

import pytest
from openlineage.common.provider.snowflake import fix_account_name, fix_snowflake_sqlalchemy_uri


@pytest.mark.parametrize(
    "source,target",
    [
        # Account locator format with full region.cloud
        (
            "snowflake://user:pass@xy123456.us-east-1.aws/database/schema",
            "snowflake://xy123456.us-east-1.aws/database/schema",
        ),
        # Account locator without region/cloud - defaults added
        (
            "snowflake://xy123456/database/schema",
            "snowflake://xy123456.us-west-2.aws/database/schema",
        ),
        # Account locator with region only - cloud derived from region
        (
            "snowflake://xy12345.ap-southeast-1/database/schema",
            "snowflake://xy12345.ap-southeast-1.aws/database/schema",
        ),
        # Account locator with Azure
        (
            "snowflake://user:pass@xy12345.south-central-us.azure/database/schema",
            "snowflake://xy12345.south-central-us.azure/database/schema",
        ),
        # Account locator with GCP
        (
            "snowflake://user:pass@xy12345.us-east4.gcp/database/schema",
            "snowflake://xy12345.us-east4.gcp/database/schema",
        ),
        # Organization-account format - returned as-is
        (
            "snowflake://user:pass@organization-account/database/schema",
            "snowflake://organization-account/database/schema",
        ),
        # Organization-account with special chars in password
        (
            "snowflake://user:p[ass@organization-account/database/schema",
            "snowflake://organization-account/database/schema",
        ),
        (
            "snowflake://user:pass@organization]-account/database/schema",
            "snowflake://organization%5D-account/database/schema",
        ),
    ],
)
def test_snowflake_sqlite_account_urls(source, target):
    assert fix_snowflake_sqlalchemy_uri(source) == target


# Unit Tests using pytest.mark.parametrize
@pytest.mark.parametrize(
    "name, expected",
    [
        # Account locator format (no hyphen) - add defaults
        ("xy12345", "xy12345.us-west-2.aws"),  # No region/cloud
        ("xy12345.us-west-1", "xy12345.us-west-1.aws"),  # Region only, cloud derived from region
        ("xy12345.us-west-1.aws", "xy12345.us-west-1.aws"),  # Already complete locator
        ("xy12345.us-west-2.gcp", "xy12345.us-west-2.gcp"),  # Already complete locator for GCP
        ("abc123.east-us-2.azure", "abc123.east-us-2.azure"),  # Azure complete
        ("xy12345aws", "xy12345aws.us-west-2.aws"),  # Account locator without hyphen
        # Organization-account format (contains hyphen) - return as-is
        ("myorg-account", "myorg-account"),  # Organization-account format
        ("my-organization-1234", "my-organization-1234"),  # Organization-account with multiple hyphens
        ("org123-account456", "org123-account456"),  # Organization-account format
        # Account locator with hyphen - region/cloud must be kept
        ("acctlocator-withahyphen.us-west-2.aws", "acctlocator-withahyphen.us-west-2.aws"),
        ("acctlocator-withahyphen.us-west-2", "acctlocator-withahyphen.us-west-2.aws"),
        # Privatelink host names - the privatelink marker is not part of the namespace
        ("myorg-myaccount.privatelink.snowflakecomputing.com", "myorg-myaccount"),
        ("xy12345.us-east-1.privatelink", "xy12345.us-east-1.aws"),
        (
            "acctlocator-withahyphen.us-west-2.privatelink.snowflakecomputing.com",
            "acctlocator-withahyphen.us-west-2.aws",
        ),
        # Full host name - snowflakecomputing.com domain is stripped
        ("xy12345.us-east-1.aws.snowflakecomputing.com", "xy12345.us-east-1.aws"),
        ("xy12345.snowflakecomputing.com", "xy12345.us-west-2.aws"),
        ("myorg-myaccount.snowflakecomputing.com", "myorg-myaccount"),
        # Host names are case-insensitive - suffixes match in any case
        ("myorg-account.SNOWFLAKECOMPUTING.COM", "myorg-account"),
        ("xy12345.SnowflakeComputing.Com", "xy12345.us-west-2.aws"),
        ("myorg-myaccount.Privatelink.SNOWFLAKECOMPUTING.COM", "myorg-myaccount"),
        ("xy12345.us-east-1.PRIVATELINK", "xy12345.us-east-1.aws"),
        # Private link hosts carry no cloud - derive it from the region
        ("abc123.west-europe.privatelink", "abc123.west-europe.azure"),
        ("abc123.us-central1.privatelink", "abc123.us-central1.gcp"),
        ("xy12345.fhplus.us-gov-west-1.privatelink", "xy12345.fhplus.us-gov-west-1.aws"),
        (
            "xy12345.dod.us-gov-west-1.privatelink.snowflakecomputing.com",
            "xy12345.dod.us-gov-west-1.aws",
        ),
        ("xy12345.fhplus.us-gov-virginia.privatelink", "xy12345.fhplus.us-gov-virginia.azure"),
        ("xy12345.us-west-2-gov.privatelink", "xy12345.us-west-2-gov.aws"),
        ("org-acct.privatelink", "org-acct"),
        # Region only - cloud is derived from the region, not always aws
        ("xy12345.west-europe", "xy12345.west-europe.azure"),
        ("xy12345.us-central1", "xy12345.us-central1.gcp"),
        # China hosts end in .snowflakecomputing.cn
        ("org-acct.snowflakecomputing.cn", "org-acct"),
        ("xy12345.cn-northwest-1.aws.snowflakecomputing.cn", "xy12345.cn-northwest-1.aws"),
        # A repeated region.cloud (Airflow appends the connection region) collapses
        ("xy12345.us-west-2.gcp.us-west-2.gcp", "xy12345.us-west-2.gcp"),
        # Each part after the account is kept only once, in any repeated form
        ("xy12345.us-west-2.aws.us-west-2", "xy12345.us-west-2.aws"),
        ("xy12345.us-west-2.us-west-2", "xy12345.us-west-2.aws"),
        ("xy12345.us-west-2.us-west-2.aws", "xy12345.us-west-2.aws"),
        # The old global account form carries no region or cloud
        ("org-acct.global", "org-acct"),
        ("acct-abc123.global.snowflakecomputing.com", "acct-abc123"),
        ("org-acct.privatelink.global", "org-acct"),
        ("org-acct.global.", "org-acct"),
        ("xy12345.us-east-1.privatelink.us-east-1", "xy12345.us-east-1.aws"),
    ],
)
def test_fix_account_name(name, expected):
    assert fix_account_name(name) == expected
    assert (
        fix_snowflake_sqlalchemy_uri(f"snowflake://{name}/database/schema")
        == f"snowflake://{expected}/database/schema"
    )
