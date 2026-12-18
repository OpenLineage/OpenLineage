import { Partner } from "@site/static/ecosystem/consumers";

export const Producers: Array<Partner> = [
  {
    image: "airflow_logo_bkgd_2.svg",
    org: "Airflow",
    full_name: "Airflow",
    description: "A library integrates DAGs for automatic metadata collection.",
    docs_url: "https://airflow.apache.org/docs/apache-airflow-providers-openlineage",
    org_url: "https://airflow.apache.org",
  },
  {
    image: "anyscale_logo.png",
    org: "Anyscale",
    full_name: "Anyscale",
    description:
      "Anyscale's Lineage Tracking automatically emits OpenLineage events from Ray Data operations and MLflow model events, providing end-to-end visibility for distributed AI workloads.",
    docs_url: "https://docs.anyscale.com/lineage",
    org_url: "https://www.anyscale.com",
  },
  {
    image: "dagster_logo_lg.svg",
    org: "Dagster",
    full_name: "Dagster",
    description: "A library converts Dagster events to OpenLineage events and emits them to an OpenLineage backend.",
    docs_url: "",
    org_url: "https://dagster.io",
  },
  {
    image: "dbt_logo_bkgd_2.svg",
    org: "dbt",
    full_name: "dbt",
    description: "A wrapper script uses the OpenLineage client for automatic collection of metadata from dbt.",
    docs_url: "",
    org_url: "https://www.getdbt.com",
  },
  {
    image: "docling_horizontal_logo.png",
    org: "Docling pipelines",
    full_name: "Docling pipelines",
    description:
      "Docling pipelines is an enterprise-grade document curation pipeline for Retrieval Augmented Generation (RAG) applications. Docling-pipelines can be configured to emit OpenLineage run events at two levels of detail: a single flow-level event sequence that summarises the entire pipeline run, and per-operator events that capture the input and output of each individual DAG node.",
    docs_url:
      "https://github.com/docling-project/docling-pipelines/blob/main/docs/integrations/openlineage/OPENLINEAGE_GUIDE.md",
    org_url: "https://github.com/docling-project/docling-pipelines",
  },
  {
    image: "egeria_logo_new.svg",
    org: "Egeria",
    full_name: "Egeria",
    description:
      "Egeria's OpenLineage integration publishes events to lineage integration connectors with OpenLineage listeners registered in the same instance of the Lineage Integrator OMIS.",
    docs_url: "https://egeria-project.org/features/lineage-management/overview/#the-openlineage-standard",
    org_url: "https://github.com/odpi/egeria",
  },
  {
    image: "feast_logo.svg",
    org: "Feast",
    full_name: "Feast",
    description:
      "Feast's native OpenLineage integration automatically emits lineage events during feature store operations (feast apply and feast materialize), enabling ML teams to track feature lineage.",
    docs_url: "https://docs.feast.dev/reference/openlineage",
    org_url: "https://feast.dev",
  },
  {
    image: "flink_logo.svg",
    org: "Flink",
    full_name: "Flink",
    description: "The OpenLineage Flink Agent uses jvm instrumentation to emit OpenLineage metadata.",
    docs_url: "",
    org_url: "https://flink.apache.org",
  },
  {
    image: "google_logo.svg",
    org: "Google Cloud",
    full_name: "Google Cloud",
    description:
      "Dataproc captures lineage events from Spark jobs and publishes them to the Dataplex Data Lineage API, which also accepts OpenLineage events using the ProcessOpenLineageRunEvent REST API method.",
    docs_url: "https://cloud.google.com/data-catalog/docs/reference/data-lineage/rest",
    org_url: "https://cloud.google.com/dataproc/docs/guides/lineage",
  },
  {
    image: "GE_logo.svg",
    org: "Great Expectations",
    full_name: "Great Expectations",
    description:
      "The OpenLineageValidationAction collects dataset metadata from the Great Expectations ValidationAction.",
    docs_url: "",
    org_url: "https://greatexpectations.io",
  },
  {
    image: "hamilton_logo.png",
    org: "DAGWorks Inc.",
    full_name: "Hamilton",
    description:
      "Using Hamilton's OpenLineageAdapter, you can automatically push data lineage information via any OpenLineage Client.",
    docs_url: "https://hamilton.dagworks.io/",
    org_url: "https://github.com/dagworks-inc/hamilton",
  },
  {
    image: "ibm_logo_bkgd.svg",
    org: "IBM",
    full_name: "IBM",
    description:
      "IBM watsonx.data emits OpenLineage events from its query and processing engines, capturing lineage for structured workloads. Watsonx.data integration emits OpenLineage events from ingestion and transformation pipelines, including those that process unstructured data.",
    docs_url: "https://www.ibm.com/docs/en/watsonx/wdi/saas?topic=lineage-openlineage-integration",
    org_url: "https://www.ibm.com/products/watsonx-data-intelligence/data-lineage",
  },
  {
    image: "keboola_logo_lg.svg",
    org: "Keboola",
    full_name: "Keboola",
    description:
      "Keboola's OpenLineage integration automatically pushes all job information to an OpenLineage-compatible API endpoint.",
    docs_url: "https://app.swaggerhub.com/apis-docs/keboola/job-queue-api/1.3.1#/Jobs/getJobOpenApiLineage",
    org_url:
      "https://docs.google.com/presentation/d/e/2PACX-1vTCfQcWUM_9e-lNlBqtaWLPjQ7ihvwHPjq0sJ47eJjjc0zNoLXlWOdcznE90t6IVNGBWFwGZBoU-d-o/pub?start=true&loop=true&delayms=3000&slide=id.g136261d2e68_0_1",
  },
  {
    image: "prefect_logo.png",
    org: "Prefect",
    full_name: "Prefect",
    description:
      "OpenLineage-Prefect leverages the OpenLineage Python Client to collect, adapt and emit standard run-level information plus deployment, version, parent-run, and dataset information. Note: experimental and in active development.",
    docs_url: "https://openlineage.io/docs/integrations/prefect/",
    org_url: "https://github.com/PrefectHQ/prefect",
  },

  {
    image: "snowflake_logo.svg",
    org: "Snowflake",
    full_name: "Snowflake",
    description:
      "Snowflake's OpenLineage Adapter creates an account-scoped view from ACCESS_HISTORY and QUERY_HISTORY to output each query that accesses tables in OpenLineage JsonSchema specification.",
    docs_url: "https://github.com/Snowflake-Labs/OpenLineage-AccessHistory-Setup",
    org_url: "https://developers.snowflake.com/",
  },
  {
    image: "spark_logo.svg",
    org: "Spark",
    full_name: "Spark",
    description: "The OpenLineage Spark Agent uses jvm instrumentation to emit OpenLineage metadata.",
    docs_url: "",
    org_url: "https://spark.apache.org",
  },
  {
    image: "trino_og.svg",
    org: "Trino",
    full_name: "Trino",
    description:
      "The OpenLineage event listener plugin allows streaming of lineage information, encoded in JSON format aligned with OpenLineage specification, to an external, OpenLineage copmpatible API, by POSTing them to a specified URI.",
    docs_url: "https://trino.io/docs/current/admin/event-listeners-openlineage.html",
    org_url: "https://trino.io/",
  },
  {
    image: "Logocombo_SnapLogic_RGB.svg",
    org: "SnapLogic",
    full_name: "SnapLogic",
    description:
      "SnapLogic's Data Lineage feature supports automated collection of data lineage metadata from SnapLogic Pipelines. This metadata is made available in Open Lineage format to the consumers.",
    docs_url: "https://www.snaplogic.com/blog/snaplogic-loves-openlineage",
    org_url: "https://www.snaplogic.com/",
  },
  {
    image: "matillion_logo.svg",
    org: "Matillion",
    full_name: "Matillion",
    description:
      "Matillion's Lineage Events API provides a feed of metadata events in OpenLineage format from across your Data Productivity Cloud landscape.",
    docs_url: "https://docs.matillion.com/data-productivity-cloud/hub/docs/data-lineage",
    org_url: "https://matillion.com/",
  },
  {
    image: "provero_logo.svg",
    org: "Provero",
    full_name: "Provero",
    description:
      "Provero is a declarative data quality engine (Apache 2.0) that natively emits spec-compliant OpenLineage RunEvents with DataQualityAssertionsDatasetFacet and DataQualityMetricsInputDatasetFacet.",
    docs_url: "https://github.com/provero-org/provero/blob/main/provero-core/src/provero/exporters/openlineage.py",
    org_url: "https://github.com/provero-org/provero",
  },
  {
    image: "oleander_logo_full.png",
    org: "oleander",
    full_name: "oleander",
    description:
      "Data Observability. Simplified. Unified API for lineage metadata interoperability across platforms like Airflow, Spark, Flink and more.",
    docs_url: "https://docs.oleander.dev/",
    org_url: "https://oleander.dev/",
  },
  {
    image: "debezium_logo.svg",
    org: "Debezium",
    full_name: "Debezium",
    description:
      "Debezium's OpenLineage integration automatically emits all connector information as OpenLineage metadata",
    docs_url: "https://debezium.io/documentation/reference/integrations/openlineage.html",
    org_url: "https://debezium.io/",
  },
  {
    image: "foundational_logo.svg",
    org: "Foundational",
    full_name: "Foundational",
    description:
      "Foundational exports code-time lineage as OpenLineage events, derived from static analysis of pipeline code across any type of programming language such as Python, Java, COBOL, Scala and more, for consumption by any OpenLineage-compatible catalog.",
    docs_url: "https://docs.foundational.io/en/articles/10304496-openlineage-support-in-foundational",
    org_url: "https://www.foundational.io/",
  },
  {
    image: "art30_emit_logo.svg",
    org: "art30-emit",
    full_name: "art30-emit",
    description:
      "art30-emit is an open-source Python package that emits OpenLineage events from code that emits none today, such as a Lambda function, a cron job or a stored procedure behind a shell wrapper, as a context manager or a wrapper around any command. The events carry a custom job facet with the processing purpose and legal basis a GDPR Art. 30 record needs.",
    docs_url: "https://github.com/cordata-tech/art30-emit#readme",
    org_url: "https://cordata.tech/",
  },
];
