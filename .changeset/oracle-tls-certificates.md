---
"@libredb/provider-oracle": patch
---

In Thin mode, a TLS connection that carries a CA certificate opens.
The driver took the certificates and the key, handed to it as one text, as the client certificate, its key and the CA alike, so nearly every such connection failed before the server was asked for anything (NJS-505), with a client certificate as without.
Now the CA certificate checks the server, and a client certificate is shown with its key.
Without a CA certificate the runtime's own authorities check the server beside a client certificate too, where only that certificate was trusted.
Each field is read for what it is for alone, whatever else was pasted with it.
A client certificate without its key, a key without its certificate or of another one, a key that needs a passphrase, and a certificate field that holds no certificate are refused by name.
