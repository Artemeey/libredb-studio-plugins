---
"@libredb/provider-trino": patch
---

A row of 1 MiB and more whose arrays, maps and rows have more than 250,000 items together shows these as the text Trino wrote, and the result says in which columns.
Parsed, they would take many times the size of that text.
