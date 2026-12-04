# Security

Please don't open a public issue for a vulnerability. Report it privately
through GitHub's [private vulnerability reporting](https://github.com/saksham101s/Distributed-rag-system/security/advisories/new),
or email sakshamupreti101@gmail.com. You'll get a reply within a few days.

## Things to know before deploying

- The `/api/v1/chaos/*` endpoints exist for demos and tests. They are off unless
  `CHAOS_ENABLED=true`; never enable them on a public deployment.
- Without `API_KEYS` the API is open. Set keys with roles
  (`key:reader,key2:admin`) and `RATE_LIMIT_PER_MINUTE` on anything reachable
  from the internet.
- gRPC between the coordinator and the shards is plaintext; keep the shards on
  a private network.
