# Security

## Report a vulnerability

Report privately through [GitHub security advisories](https://github.com/l-ndr/linked-flow/security/advisories/new). If the form is unavailable, email the [enforcement contact in the code of conduct](CODE_OF_CONDUCT.md#enforcement) with the subject `LinkedFlow security report`. Keep security reports out of public issues.

Include the affected version, operating system and a minimal reproduction using synthetic data. Omit real transcripts, keys, tokens and database copies.

Fixes go into the newest release only.

## Trust boundaries

- **Embedded database.** Run under a dedicated identity in a private directory on trusted storage. Treat anyone with filesystem access as able to read the database. The engine assumes trusted paths, database files and backups.
- **Scope and sharing.** The application authorizes reads, writes, exports and forks. Organization, owner and author filters only select results. A fork can share bodies and current entity metadata across sessions. Use separate stores for independent trust boundaries and check access before creating cross-scope branches.
- **Local files.** Treat metadata, previews, search terms, positions, embeddings and change records as sensitive. Protect the catalog, transcript segments, archive and backups together. The engine provides no built-in per-tenant encryption or secure erasure. Compaction cannot guarantee deletion from storage media or snapshots.
- **Input and export.** Redact before ingest. The native CLI accepts content supplied by the caller. Review adapter output for secrets. Treat retrieved agent text and tool output as untrusted data. Run commands only through an independently authorized host.
- **Recovery.** Checksums detect accidental corruption. Authenticate the source of snapshots separately, limit restore size and segment count, and leave headroom for verification. Test recovery on a separate volume. Keep an independent backup before catalog changes.
- **Network service.** Bind to loopback or a private network. Terminate TLS on a trusted endpoint, authenticate callers, enforce authorization and bound requests there. Both server tokens permit reading the entire store. Keep credentials, model endpoints and archive permissions private. See [server configuration](docs/server.md) and [operations](docs/operations.md).
- **Builds.** Build containers from a clean source directory. The supplied directory contexts restrict inputs. An independently prepared tar stream can include everything its producer placed in the archive. Inspect the archive before sending it to a builder.
