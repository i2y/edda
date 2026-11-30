# Requests and Values

Requests and values use the same protocols as Romancy (Go) and Shikibu (Ruby), so instances written in different runtimes can communicate through one database.

## Requests

A request travels on the target's direct channel `durax.request.{name}:{instance}`. Its wire message is `{"id": "...", "data": ...}`. Answers accumulate on `durax.reply:{instance}:{request id}` as:

- `{"state": "accepted"}`
- `{"state": "done", "data": ...}`
- `{"state": "rejected", "reason": "..."}`

```python
@workflow
async def service(ctx: WorkflowContext):
    req = await receive_request(ctx, "double")
    await req.respond(ctx, {"value": req.data["value"] * 2})

answer = await app.request(instance_id, "double", {"value": 21})
```

`receive_request` accepts an optional timeout and a pydantic `request_type`. `app.request` accepts a caller-chosen `request_id`, timeout and pydantic `response_type`. Reusing the id of an answered request returns its first answer without a new delivery. Rejections raise `RequestRejectedError`; an instance that ends without answering raises `RequestUnansweredError`.

## Values

`set_value` publishes small pieces of workflow state for readers outside the workflow:

```python
await set_value(ctx, "progress", {"percent": 40})
progress = await app.get_value(instance_id, "progress", default={})
```

The value file is `/actor/{instance}/.durax/values/{key}` and contains JSON. This path is shared with the other runtimes. Values survive recur and remain readable after the workflow ends. Keys are 1–200 bytes and may not contain `/`.
