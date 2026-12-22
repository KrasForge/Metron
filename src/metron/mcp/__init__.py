"""``metron serve``: the lakehouse for agents, as two MCP servers. docs/architecture/0005-mcp-servers.md

access          who calls, what they may do, and the audit log
data            metron-mcp: tables, contracts, queries, quarantine, promotion
orchestration   orchestrator-mcp: partitions, backfills, circuits
sandbox         runs SQL of a caller in a process of its own (worker)
server          the protocol, over stdio or HTTP
"""
