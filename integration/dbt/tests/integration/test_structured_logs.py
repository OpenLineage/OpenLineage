# Copyright 2018-2026 contributors to the OpenLineage project
# SPDX-License-Identifier: Apache-2.0

from utils.event_validation import get_events_by_type, validate_event_schema


class TestStructuredLogs:
    """Test dbt structured logs mode with detailed event validation."""

    def test_structured_logs_event_hierarchy(self, dbt_runner, reset_test_server):
        """Test structured logs mode with detailed event hierarchy validation."""
        # Clear any existing events (done by reset_test_server fixture)
        result = dbt_runner.run_dbt_command(["seed"])
        assert result["success"], f"dbt seed failed: {result['output']}"

        # Run with structured logs mode using dbt-ol for a single model
        result = dbt_runner.run_dbt_ol_command(
            [
                "--consume-structured-logs",
                "run",
                "--select",
                "stg_customers",
                "--openlineage-dbt-job-name",
                "structured-logs",
            ]
        )
        assert result["success"], f"dbt-ol run with structured logs failed: {result['output']}"

        # Get events
        events = dbt_runner.get_events()
        print(f"Total events received: {len(events)}")

        print(result["output"])

        # Should have at least 6 events
        assert len(events) >= 6, f"Expected at least 6 events, got {len(events)}"

        # Validate all events have proper schema
        for event in events:
            assert validate_event_schema(event), f"Invalid event schema: {event}"

        # Categorize events by JobTypeJobFacet
        job_events = []
        model_events = []
        sql_events = []

        for event in events:
            job_facets = event.get("job", {}).get("facets", {})
            job_type_facet = job_facets.get("jobType", {})
            job_type = job_type_facet.get("jobType") if job_type_facet else None

            if job_type == "JOB":
                job_events.append(event)
            elif job_type == "MODEL":
                model_events.append(event)
            elif job_type == "SQL":
                sql_events.append(event)
            else:
                print(f"Warning: Event without recognized jobType: {job_type}")

        print(f"Job events: {len(job_events)}")
        print(f"Model events: {len(model_events)}")
        print(f"SQL events: {len(sql_events)}")

        # Should have exactly 2 job-level events (START and COMPLETE)
        assert len(job_events) == 2, f"Expected 2 job events, got {len(job_events)}"
        job_start_events = get_events_by_type(job_events, "START")
        job_complete_events = get_events_by_type(job_events, "COMPLETE")

        assert len(job_start_events) == 1, f"Expected 1 job START event, got {len(job_start_events)}"
        assert len(job_complete_events) == 1, f"Expected 1 job COMPLETE event, got {len(job_complete_events)}"

        assert job_start_events[0]["job"]["name"] == "structured-logs", (
            "Expected job name to be structured-logs"
        )
        assert job_complete_events[0]["job"]["name"] == "structured-logs", (
            "Expected job name to be structured-logs"
        )

        # Should have exactly 2 model-level events (START and COMPLETE)
        assert len(model_events) == 2, f"Expected 2 model events, got {len(model_events)}"
        model_start_events = get_events_by_type(model_events, "START")
        model_complete_events = get_events_by_type(model_events, "COMPLETE")
        assert len(model_start_events) == 1, f"Expected 1 model START event, got {len(model_start_events)}"
        assert len(model_complete_events) == 1, (
            f"Expected 1 model COMPLETE event, got {len(model_complete_events)}"
        )

        # Rest should be SQL events (at least 2, likely more for START/COMPLETE pairs)
        assert len(sql_events) >= 2, f"Expected at least 2 SQL events, got {len(sql_events)}"
        sql_start_events = get_events_by_type(sql_events, "START")
        sql_complete_events = get_events_by_type(sql_events, "COMPLETE")

        assert len(sql_start_events) >= 1, f"Expected at least 1 SQL START event, got {len(sql_start_events)}"
        assert len(sql_complete_events) >= 1, (
            f"Expected at least 1 SQL COMPLETE event, got {len(sql_complete_events)}"
        )

        # Get job run ID for parent validation
        job_run_id = job_events[0]["run"]["runId"]

        # Validate model events have ParentRunFacet pointing to job events
        for model_event in model_events:
            run_facets = model_event.get("run", {}).get("facets", {})
            parent_run_facet = run_facets.get("parent", {})

            assert parent_run_facet, f"Model event missing ParentRunFacet: {model_event}"
            parent_run_id = parent_run_facet.get("run", {}).get("runId")
            assert parent_run_id == job_run_id, (
                f"Model event parent run ID {parent_run_id} doesn't match job run ID {job_run_id}"
            )

        # Get model run ID for SQL parent validation
        model_run_id = model_events[0]["run"]["runId"]

        # Validate SQL events have ParentRunFacet pointing to model events
        for sql_event in sql_events:
            run_facets = sql_event.get("run", {}).get("facets", {})
            parent_run_facet = run_facets.get("parent", {})

            assert parent_run_facet, f"SQL event missing ParentRunFacet: {sql_event}"
            parent_run_id = parent_run_facet.get("run", {}).get("runId")
            assert parent_run_id == model_run_id, (
                f"SQL event parent run ID {parent_run_id} doesn't match model run ID {model_run_id}"
            )

        # Validate event ordering (START before COMPLETE for each level)
        for level_events, level_name in [(job_events, "job"), (model_events, "model"), (sql_events, "sql")]:
            start_events = get_events_by_type(level_events, "START")
            complete_events = get_events_by_type(level_events, "COMPLETE")

            if start_events and complete_events:
                start_time = start_events[0]["eventTime"]
                complete_time = complete_events[0]["eventTime"]
                assert start_time < complete_time, (
                    f"{level_name} START event should come before COMPLETE event"
                )

        print("✅ All event hierarchy validations passed!")

        # Print summary for debugging
        print("\n=== Event Summary ===")
        print(
            f"Job events: {len(job_events)} (START: {len(job_start_events)}, "
            f"COMPLETE: {len(job_complete_events)})"
        )
        print(
            f"Model events: {len(model_events)} (START: {len(model_start_events)}, "
            f"COMPLETE: {len(model_complete_events)})"
        )
        print(
            f"SQL events: {len(sql_events)} (START: {len(sql_start_events)}, "
            f"COMPLETE: {len(sql_complete_events)})"
        )
        print(f"Total events: {len(events)}")

    def test_singular_test_data_quality_assertions(self, dbt_runner, reset_test_server):
        """Test that singular dbt tests emit DataQualityAssertionsDatasetFacet on parent datasets."""
        result = dbt_runner.run_dbt_command(["seed"])
        assert result["success"], f"dbt seed failed: {result['output']}"

        result = dbt_runner.run_dbt_command(["run"])
        assert result["success"], f"dbt run failed: {result['output']}"

        result = dbt_runner.run_dbt_ol_command(
            [
                "--consume-structured-logs",
                "test",
                "--select",
                "assert_positive_order_amounts",
            ]
        )
        assert result["success"], f"dbt-ol test with structured logs failed: {result['output']}"

        events = dbt_runner.get_events()
        assert len(events) > 0, "Expected at least some events"

        # Find COMPLETE events for the singular test job (jobType TEST, not SQL sub-jobs)
        complete_events = [
            e
            for e in events
            if e.get("eventType") == "COMPLETE"
            and "assert_positive_order_amounts" in e.get("job", {}).get("name", "")
            and e.get("job", {}).get("facets", {}).get("jobType", {}).get("jobType") == "TEST"
        ]

        assert len(complete_events) >= 1, (
            f"Expected at least 1 COMPLETE event for assert_positive_order_amounts, "
            f"got {len(complete_events)}. Events: {[e.get('job', {}).get('name') for e in events]}"
        )

        # Each COMPLETE event for the singular test should have inputs with dataQualityAssertions
        for event in complete_events:
            inputs = event.get("inputs", [])
            assert len(inputs) >= 1, (
                f"Expected COMPLETE event for singular test to have inputs with assertions, "
                f"got empty inputs. Event: {event.get('job', {}).get('name')}"
            )

            # All inputs should have dataQualityAssertions facet
            inputs_with_assertions = [
                inp for inp in inputs if "dataQualityAssertions" in inp.get("facets", {})
            ]
            assert len(inputs_with_assertions) == len(inputs), (
                f"Expected all inputs to have dataQualityAssertions facet, "
                f"but only {len(inputs_with_assertions)}/{len(inputs)} do. Inputs: {inputs}"
            )

            # The input with assertions should reference 'orders' model
            orders_inputs = [inp for inp in inputs_with_assertions if "orders" in inp.get("name", "")]
            assert len(orders_inputs) >= 1, (
                f"Expected dataQualityAssertions to be attached to 'orders' dataset, "
                f"but assertion was on: {[inp.get('name') for inp in inputs_with_assertions]}"
            )

            # Validate the assertion facet structure
            assertion_facet = orders_inputs[0]["facets"]["dataQualityAssertions"]
            assertions = assertion_facet.get("assertions", [])
            assert len(assertions) >= 1, f"Expected at least one assertion, got: {assertion_facet}"

            assertion = assertions[0]
            assert "assertion" in assertion, f"Assertion missing 'assertion': {assertion}"
            assert "success" in assertion, f"Assertion missing 'success': {assertion}"
            # A singular test is classified as "singular"; its name is in `name`.
            assert assertion["assertion"] == "singular", (
                f"Expected assertion classification 'singular', got: {assertion['assertion']}"
            )
            assert assertion["name"] == "assert_positive_order_amounts", (
                f"Expected assertion name 'assert_positive_order_amounts', got: {assertion.get('name')}"
            )

        print("✅ Singular test DataQualityAssertions validation passed!")

    def test_singular_test_multi_table_data_quality_assertions(self, dbt_runner, reset_test_server):
        """Test that singular tests joining multiple tables attach assertions to all parent datasets."""
        result = dbt_runner.run_dbt_command(["seed"])
        assert result["success"], f"dbt seed failed: {result['output']}"

        result = dbt_runner.run_dbt_command(["run"])
        assert result["success"], f"dbt run failed: {result['output']}"

        result = dbt_runner.run_dbt_ol_command(
            [
                "--consume-structured-logs",
                "test",
                "--no-partial-parse",
                "--select",
                "assert_customer_order_consistency",
            ]
        )
        assert result["success"], f"dbt-ol test failed: {result['output']}"

        events = dbt_runner.get_events()

        complete_events = [
            e
            for e in events
            if e.get("eventType") == "COMPLETE"
            and "assert_customer_order_consistency" in e.get("job", {}).get("name", "")
            and e.get("job", {}).get("facets", {}).get("jobType", {}).get("jobType") == "TEST"
        ]

        assert len(complete_events) == 1, (
            f"Expected 1 TEST COMPLETE event for assert_customer_order_consistency, "
            f"got {len(complete_events)}"
        )

        event = complete_events[0]
        inputs = event.get("inputs", [])

        # Should have assertions on both referenced tables: customers and orders
        inputs_with_assertions = [inp for inp in inputs if "dataQualityAssertions" in inp.get("facets", {})]
        assert len(inputs_with_assertions) == 2, (
            f"Expected dataQualityAssertions on both parent datasets (customers + orders), "
            f"got {len(inputs_with_assertions)}: {[i['name'] for i in inputs_with_assertions]}"
        )

        input_names = {inp["name"] for inp in inputs_with_assertions}
        assert any("customers" in name for name in input_names), (
            f"Expected 'customers' dataset in inputs with assertions, got: {input_names}"
        )
        assert any("orders" in name for name in input_names), (
            f"Expected 'orders' dataset in inputs with assertions, got: {input_names}"
        )

        # Each input should have the assertion with the correct name
        for inp in inputs_with_assertions:
            assertions = inp["facets"]["dataQualityAssertions"]["assertions"]
            assert len(assertions) == 1
            assert assertions[0]["assertion"] == "singular"
            assert assertions[0]["name"] == "assert_customer_order_consistency"
            assert "success" in assertions[0]

        print("✅ Multi-table singular test DataQualityAssertions validation passed!")
