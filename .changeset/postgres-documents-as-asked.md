---
"@libredb/provider-postgres": patch
---

The documents and arrays of a large result take less memory.
They are read a part of the result at a time, as Studio takes the rows, where every row that waited was read already.
A row of 1 MiB and more whose documents and arrays have more than 250,000 items together shows these as the server's own text, and the result says in which columns: parsed, they would take many times the size of that text.
