---
name: cefore-reference
description: |
  Reference for Cefore (Content-Centric Networking) commands, arguments, and configuration. Use this skill whenever you need to look up Cefore CLI tool syntax, daemon management commands, FIB management (cefroute), cache status (csmgrstatus, cefstatus), pub/sub commands (cefpubfile, cefsubfile), or config file parameters. Trigger on any question or task involving cefputfile, cefgetfile, cefgetchunk, cefputstream, cefgetstream, cefinfo, cefsubfile, cefpubfile, cefnetd, csmgrd, cefroute, cefstatus, csmgrstatus, cefnetd.conf, csmgrd.conf, or cefnetd.fib. Always consult this skill before writing or editing Cefore command invocations.
---

# Cefore Reference Skill

Target: Cefore 0.12.1 (commit `9dbb3e0`), built with `./configure --enable-csmgr --enable-debug --enable-cache --enable-conpub`. Every node of one network must run the same version: 0.12.1 moved `T_ENDCHUNK` from 0x0008 to 0x0007, so a 0.12.0 node and a 0.12.1 node cannot exchange a last chunk. `references/configuration.md` and `references/daemon.md` are the 0.12.1 upstream docs; upstream did not update `Tools.md`, so `references/tools.md` carries 0.12.1 notes inline.

When asked about Cefore commands, their arguments, or configuration, consult the appropriate reference file(s) listed below. Read only what you need — start with the section that matches the user's question.

## Reference Files

- `references/tools.md` — All Cefore CLI tools: cefputfile, cefgetfile, cefgetchunk, cefputstream, cefgetstream, cefinfo, cefsubfile, cefpubfile
- `references/daemon.md` — Daemon management: cefnetd start/stop, cefstatus, cefroute (FIB management), csmgrd start/stop, csmgrstatus, log levels
- `references/configuration.md` — Config file parameters: cefnetd.conf, cefnetd.fib, cefnetd.key, csmgrd.conf, plugin.conf

## Quick Reference

### Most-used commands in this project

| Command | Purpose |
|---------|---------|
| `cefputfile uri -f path` | Publish file content |
| `cefgetfile uri -f path` | Retrieve file content |
| `cefpubfile uri -f path` | Publish via Reflexive Forwarding (pub/sub) |
| `cefsubfile uri -f outdir` | Subscribe via Reflexive Forwarding (pub/sub) |
| `cefroute add uri udp host` | Add FIB route entry |
| `cefroute del uri udp host` | Delete FIB route entry |
| `cefroute enable uri udp host` | Re-enable a downed face |
| `cefstatus` | Show cefnetd FIB/PIT/face status |
| `csmgrstatus [uri]` | Show cache manager status |
| `cefnetdstart [-d dir] [-p port]` | Start forwarding daemon |
| `cefnetdstop [-F]` | Stop forwarding daemon |
| `csmgrdstart [-d dir]` | Start cache manager |
| `csmgrdstop [-F]` | Stop cache manager |

### Common options (apply to most commands)

| Option | Description |
|--------|-------------|
| `-d config_file_dir` | Path to configuration directory (overrides `CEFORE_DIR`; 0.12.1's `cef_client_init` ignores `CEFORE_DIR`'s value and opens `/cefore/cefnetd.conf`, so pass `-d` or an explicit config dir) |
| `-p port_num` | Port number (overrides `PORT_NUM` in cefnetd.conf) |

### pub/sub mode notes

- `cefsubfile -f` takes an **output directory**, not a file path. Output files are named `RNP0x<hex>.out` — names cannot be predicted in advance.
- `cefpubfile` requires Content Store enabled on the node (`CS_MODE=1` or `CS_MODE=2`).
- cefsubfile never exits on its own after a session; it keeps listening on the URI until killed. Success detection for cefsubfile: a non-empty `RNP0x*.out` file exists in the output directory and the process exited 0 or was ended by the caller's deadline.
- 0.12.1 file tools take `-v crc32c` or `-v <private key path>`; `rsa-sha256` fails. cefpubfile `-v_TI`/`-v_RD` and cefsubfile `-v_RI`/`-v_TD` must be equal when both are given. ccninfo takes only `-v rsa-sha256` (keys under `$HOME/.ccninfo`).
- cefpubfile's Trigger Interest lifetime (`-l`) defaults to 2 s in 0.12.1 (3 s in 0.12.0).

### Default port numbers

| Daemon | Default Port |
|--------|-------------|
| cefnetd | 9695 |
| csmgrd  | 9696 (9799 before 0.12.1) |
