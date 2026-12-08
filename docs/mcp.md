# AI step: Claude over the MongoDB MCP server

The live alerts sit in MongoDB Atlas (`filing_radar.alerts`, plus `filings_live` and the October pilot `filings_8k`). Claude Desktop reaches them through the official MongoDB MCP server, read-only, so an analyst can ask in plain English ("which watchlist stocks filed today, and what move should I expect?") and Claude writes and runs the MQL.

## Set up (once, on your own machine)

1. Claude Desktop → Settings → Developer → Edit Config.
2. Add the server. The connection string goes **only** in this local file, never in the repo:

```json
{
  "mcpServers": {
    "MongoDB": {
      "type": "stdio",
      "command": "npx",
      "args": ["-y", "mongodb-mcp-server@latest", "--readOnly"],
      "env": { "MDB_MCP_CONNECTION_STRING": "<your Atlas connection string>" }
    }
  }
}
```

3. Restart Claude Desktop. `--readOnly` limits the server to read, connect and metadata tools, so Claude cannot change or delete data.

## Questions for the demo

1. "In the filing_radar database, which collections are there and what does one document in `alerts` look like?"
2. "How many alerts were HIGH, MEDIUM and LOW in the last 24 hours, not counting replays? What was the median latency in seconds?"
3. "Show the latest alert for each watchlist stock with its expected move."
4. "In `filings_8k`, how many October 2025 8-Ks carry item 2.02?"

## Checking the answers (ask it twice)

Claude's answers are checked against code that does not involve the model:

| Question | Checked against | Expected |
|---|---|---|
| 2 | `python code/queries/mongo_queries.py` (pipeline M1) | same counts and latency |
| 3 | `mongo_queries.py` (pipeline M2) | same symbols and moves |
| 4 | SEC headers, pandas and MQL in `code/transform/load_mongo.py` | 1,527 |

If Claude's number differs, its MQL is shown in the tool call, so the query can be read and corrected.
