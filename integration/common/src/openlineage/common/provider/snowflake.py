# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0

import re
from urllib.parse import quote, urlparse, urlunparse


def _cloud_for_region(region: str) -> str:
    """Derive the cloud from a Snowflake region ID.

    AWS region IDs start with two letters and a hyphen and end in
    ``-<digit>`` (or ``-<digit>-gov``), Google Cloud ones end in a
    letter followed by digits, and the rest are Azure.
    """
    region = region.lower()
    if re.fullmatch(r"[a-z]{2}-.*-\d+(?:-gov)?", region):
        return "aws"
    if re.search(r"[a-z]\d+$", region):
        return "gcp"
    return "azure"


def fix_account_name(name: str) -> str:
    """
    Normalize Snowflake account name according to OpenLineage specification.

    Snowflake supports two formats:
    1. Organization-account format (preferred): orgname-accountname
       - Never includes region or cloud in the identifier
       - Example: myorg-myaccount

    2. Account locator format (legacy): accountlocator[.region[.cloud]]
       - Examples:
         - xy12345 → xy12345.us-west-2.aws (AWS US West Oregon default)
         - xy12345.us-east-1 → xy12345.us-east-1.aws (cloud derived from region)
         - xy12345.us-east-2.aws → xy12345.us-east-2.aws
         - xy12345.east-us-2.azure → xy12345.east-us-2.azure
       Account locators can contain hyphens. A trailing
       .snowflakecomputing.<any ending> domain, .privatelink marker and
       .global suffix (the old global account form) are stripped;
       private link hosts carry no cloud, so it is derived from the
       region. This mirrors SnowflakeUtils in the Java client.
    """
    # Remove the snowflakecomputing domain if present (.com, .cn, ...),
    # and the privatelink or global marker that can precede it. Host
    # names are case-insensitive, so match case-insensitively.
    domain_index = name.lower().find(".snowflakecomputing.")
    if domain_index > 0:
        name = name[:domain_index]
    name = name.rstrip(".")
    while True:
        for suffix in (".privatelink", ".global"):
            if name.lower().endswith(suffix):
                name = name[: -len(suffix)]
                break
        else:
            break

    parts = name.split(".")

    # Keep each part after the account only once. Airflow appends the
    # connection's region to an account that may already carry it, in
    # forms such as xy12345.us-west-2.aws.us-west-2.
    rest: dict[str, str] = {}
    for part in parts[1:]:
        # privatelink/global markers are never region or cloud, wherever
        # they ended up after an appended region
        if part.lower() not in ("privatelink", "global"):
            rest.setdefault(part.lower(), part)
    parts = [parts[0], *rest.values()]

    account_part = parts[0]

    # Organization-account format never has region/cloud info, so a
    # hyphenated name with dots is a legacy account locator, which can
    # also contain hyphens
    if "-" in account_part and len(parts) == 1:
        return account_part

    if len(parts) == 1:
        # Just account locator, add default region and cloud (AWS US West Oregon)
        return f"{account_part}.us-west-2.aws"
    if len(parts) == 2:
        # account_locator.region, derive the cloud from the region
        return f"{account_part}.{parts[1]}.{_cloud_for_region(parts[1])}"
    if len(parts) == 3 and parts[1].lower() in ("fhplus", "dod"):
        # account_locator.compliance.region (SnowGov), derive the cloud
        return f"{'.'.join(parts)}.{_cloud_for_region(parts[2])}"
    # Full format: account_locator.region.cloud, or with a compliance segment
    return ".".join(parts)


def fix_snowflake_sqlalchemy_uri(uri: str) -> str:
    """Snowflake sqlalchemy connection URI has following structure:
    'snowflake://<user_login_name>:<password>@<account_identifier>/<database_name>/<schema_name>?warehouse=<warehouse_name>&role=<role_name>'
    We want to canonicalize account identifier. It can have two forms:
    - newer, in form of <organization>-<id>. In this case we want to do nothing.
    - older, composed of <id>-<region>-<cloud> where region and cloud can be
      optional in some cases. If <cloud> is omitted, it is derived from the region.
      If region and cloud are omitted, it's AWS us-west-2
    """

    try:
        parts = urlparse(uri)
    except ValueError:
        # snowflake.sqlalchemy.URL does not quote `[` and `]`
        # that's a rare case so we can run more debugging code here
        # to make sure we replace only password
        parts = urlparse(uri.replace("[", quote("[")).replace("]", quote("]")))

    hostname = parts.hostname
    if not hostname:
        return uri

    hostname = fix_account_name(hostname)
    # else - its new hostname, just return it
    return urlunparse((parts.scheme, hostname, parts.path, parts.params, parts.query, parts.fragment))
