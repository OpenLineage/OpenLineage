# OpenLineage Temporal

The OpenLineage Temporal plugin leverages the OpenLineage Python client and Temporal Interceptors to emit start, complete, and failed events.

**Note:** this integration is experimental and in active development.

## Configuration

Provide a namespace and transport

Register the plugin with a worker:

```py
client = await Client.connect("localhost:7233")
example_worker = Worker(
    client,
    task_queue="my-task-queue",
    activities=[greet, leave],
    workflows=[SayHelloWorkflow, SayByeWorkflow, ParentWorkflow, ChildWorkflow],
    plugins=[OpenLineagePlugin()]
)
```


