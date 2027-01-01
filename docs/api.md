# API reference

Generated from the source docstrings.

!!! note
    Only the public surface is documented here. `jasil._core` is internal — see
    [API stability](api-stability.md).

## Providers

::: jasil.providers

## Events

::: jasil.events

## Payload versioning

::: jasil.event_versioning

## Publishing

::: jasil.publisher

## Subscribers

::: jasil.subscribers

## Deployment profile

::: jasil.profile

## Capability report

::: jasil.capabilities

## Settings

Includes `RuntimeSources` (callables returning mail / geocoding / weather settings, passed to
`build_platform(sources=)`) and `mail_problems`, `MailProblem` and `MailProblemCode`
(validate mail settings without building a backend).

::: jasil.settings

## Correlation

::: jasil.correlation

## Audit trail

The public surface is what `jasil.audit` exports. See [Audit trail](audit.md).

::: jasil.audit

## ORM integration

::: jasil.orm

## Composition root

::: jasil.container

## Runtime handle

::: jasil.runtime

## Shutdown

::: jasil.lifecycle

## FastAPI dependencies

::: jasil.deps

## Durable jobs

::: jasil.jobs

::: jasil.jobs.registry

::: jasil.jobs.reconciliation

::: jasil.jobs.service

## Retention

::: jasil.retention

## Local thread pool

::: jasil.local_pool

## Admin and dashboards

::: jasil.admin

## Test helpers

::: jasil.testing

## Migrations

::: jasil.migrations
