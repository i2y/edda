# Sending Messages from Outside Workflows

`EddaApp` can publish channel messages from application code:

```python
await app.send_to_workflow(instance_id, "approval", {"approved": True})
await app.publish_to_channel("news", {"title": "hello"})
```

`send_to_workflow` stores on the direct mailbox channel `{channel}:{instance}`. `publish_to_channel` stores on the shared channel, so broadcast subscribers fan out and competing subscribers compete for the message.

The target instance must exist and must not be completed, failed or cancelled. Sealed-channel capability checks are the same as for CloudEvents ingress; pass `capability_token` when needed. The message is stored before waiting subscribers are woken. When application code is inside a storage transaction, the message joins that transaction and the wake runs after commit.
