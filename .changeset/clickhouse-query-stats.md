---
"@libredb/provider-sdk": minor
"@libredb/provider-clickhouse": minor
---

The console execute answer carries the statement's figures (`ExecuteAnswer.stats`): a bounded list of provider-described
items `{ key, label, value, unit?, hint? }`, with an optional `inline: true` marking the figures a person reads at a
glance, so the host and the UI render the figures a provider gives without knowing any engine's counters.
The ClickHouse provider describes its statement's rows and bytes read, memory usage (ClickHouse 25.11+), the result's
own rows, the written rows and bytes, the rows it expected to read and the rows before a LIMIT
(`rows_before_limit_at_least` of a finished JSON answer).
Rows read, bytes read and result rows come from the JSON envelope instead of the early summary header, and zero counts
(which ClickHouse also uses for unknown values) are left out.
