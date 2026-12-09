# Harness platform memory and skills integration

The harness's reviewed platform profiles use this server's existing `AgentSource`, store, threads and runs.
The source remains `agent_harness.agents.serving:source`; this server's generated route schemas and identity
rules do not change. [Full operating map](https://github.com/lcoleman0422/agent-harness/blob/main/docs/AGENT_MEMORY_AND_SKILLS.md),
[registration and deployment guide](https://github.com/lcoleman0422/agent-harness/blob/main/docs/PLATFORM_AGENT_INTEGRATION.md).

The profile groups are estate, Quantlay, Quantmodel, the scientific data plane, public résumé Ask, marketing
and an authenticated adult household. The marketing registry team pins six member versions and uses the
server's existing run-token propagation so members act for the leader's tenant/person.

An optional `HARNESS_AGENT_PROFILES` JSON deployment list asks the harness source to register profiles and seed
absent memory in this server's actual store. Run bootstrap with one administrative writer, then leave it
disabled on normal replicas. `HARNESS_PROFILE_UPDATE=1` explicitly permits reviewed record changes. Existing
memory files are preserved. Models and tools come from the configured fleet/MCP catalog, with no custom tool
grants by default.

The source's model file mounts are tenant-bound project context, shared team memory, agent experience and
domain/person memory. Project/policy/shipped-skill writes are denied to model file tools. This is distinct from
the raw `/store` API, which permits the caller's entire tenant and does not enforce private-person or model
filesystem rules. Keep it administrative or provide the needed person/role access control before exposing a
private-memory client. Public résumé, Quantlay readers, internal business and family bindings use separate
tenants; the installer rejects mixing these audiences.

The résumé's current constrained proxy selects `resume-ask` and visitor-scoped thread/run operations without
forwarding arbitrary store/config/approval routes. Other frontends need their own bounded adapter and actual
source/tool context. This integration adds local profile assets and registration support; it does not connect
accounts, deploy a server, modify Cedar policy or activate a publication/calendar/scientific tool.
