# AI agents / MCP quickstart

PublicQuery is agent-native: the same API that serves REST is exposed as an MCP
server (streamable HTTP, stateless) at:

```
https://api.example.com/mcp
```

Run `server/mcp_server.py` against your own store to expose it.

## Claude Code

```bash
claude mcp add --transport http public-query \
  https://api.example.com/mcp
```

## Cursor (`your MCP client config`)

```json
{
  "mcpServers": {
    "public-query": {
      "url": "https://api.example.com/mcp"
    }
  }
}
```

## Claude Desktop (`claude_desktop_config.json`, via the mcp-remote bridge)

```json
{
  "mcpServers": {
    "public-query": {
      "command": "npx",
      "args": [
        "mcp-remote",
        "https://api.example.com/mcp"
      ]
    }
  }
}
```

## Generic Python client

```python
import asyncio
from mcp import ClientSession
from mcp.client.streamable_http import streamablehttp_client

async def main():
    url = "https://api.example.com/mcp"
    async with streamablehttp_client(url) as (r, w, _):
        async with ClientSession(r, w) as s:
            await s.initialize()
            res = await s.call_tool("search_records", {"query": "BROOKLYN BREWERY", "limit": 5})
            print(res.structuredContent)

asyncio.run(main())
```

## Tools (10)

| tool | what it does |
|---|---|
| `list_datasets` | every dataset w/ counts, dates, license |
| `data_freshness` | per-source refresh currency + staleness alerts |
| `search_records` | free-text search across all datasets |
| `records_for_entity` | records for a business name, canonical-entity aware |
| `get_canonical_entity` | one canonical entity's full dossier |
| `what_entity_owns` | the parcels an entity OWNS (portfolio) |
| `records_at_address` | everything at a street address via the parcel spine |
| `records_at_parcel` | everything at one parcel (owner + records + context) |
| `area_context` | ACS/FEMA/BLS/NOAA/EIA stack for a location |
| `get_record` | one record with full source lineage |

Example agent query: *"Who owns 167-15 Hillside Avenue in Queens, and what else
is on record about them?"* → `records_at_address` → owner LLC + its permits,
evictions, EPA facility, SoS registrations; `what_entity_owns` for the rest of
the portfolio.

## SDKs

- Python: `pip install public-query` — `import public-query; public-query.Client(api_key=...)` + the `public-query` CLI
- JS/TS: `npm install public-query-sdk` — `import { Client } from "public-query-sdk"`

Both are thin (zero dependencies), published on PyPI/npm, and live-verified.
