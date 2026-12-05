# API Reference

## Core

### EddaApp

::: edda.EddaApp

### workflow

::: edda.workflow

### activity

::: edda.activity

### get_activity_info

::: edda.get_activity_info

### ActivityInfo

::: edda.ActivityInfo

### WorkflowContext

::: edda.WorkflowContext

### stop_requested

::: edda.stop_requested

---

## Instance Search

### find_instances

::: edda.EddaApp.find_instances

---

## Timer Functions

### sleep

::: edda.sleep

### sleep_until

::: edda.sleep_until

---

## Events

### wait_event

::: edda.wait_event

### send_event

::: edda.send_event

### ReceivedEvent

::: edda.ReceivedEvent

### EventTimeoutError

::: edda.EventTimeoutError

---

## Channel-based Messaging

### subscribe

::: edda.subscribe

### unsubscribe

::: edda.unsubscribe

### receive

::: edda.receive

### publish

::: edda.publish

### send_to

::: edda.send_to

### ChannelMessage

::: edda.ChannelMessage

---

## Compensation

### compensation

::: edda.compensation

### on_failure

::: edda.on_failure

### register_compensation

::: edda.register_compensation

---

## Transactional Outbox

### OutboxRelayer

::: edda.OutboxRelayer

### send_event_transactional

::: edda.send_event_transactional

---

## Hooks

### WorkflowHooks

::: edda.WorkflowHooks

### HooksBase

::: edda.HooksBase

---

## Retry

### RetryPolicy

::: edda.RetryPolicy

### RetryExhaustedError

::: edda.RetryExhaustedError

### TerminalError

::: edda.TerminalError

---

## WSGI

### create_wsgi_app

::: edda.create_wsgi_app
