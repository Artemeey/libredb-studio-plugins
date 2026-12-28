---
"@libredb/provider-clickhouse": patch
---

The arrays, maps, tuples and documents of a large result take less memory, and a result without floats is read faster.
The rows that Studio has taken are not kept until the next ones come any more.
A row of 1 MiB and more whose arrays, maps, tuples and documents have more than 250,000 items together shows these as the text ClickHouse wrote, and the result says in which columns: parsed, they would take many times the size of that text.
