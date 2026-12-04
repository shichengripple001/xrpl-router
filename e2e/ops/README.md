# Helper scripts for the test deployment

These are the scripts used to run the end-to-end tests on the proof-of-concept nodes. They assume
that deployment's paths (`/space/...`) and are examples, not a product.

| Script | What it does |
|---|---|
| `ssm.sh` | Run a shell command on an instance through AWS Systems Manager (`SSM_PROFILE`, `SSM_I`, `SSM_R`) |
| `upload.sh LOCAL REMOTE` | Copy a file to an instance through `ssm.sh`, in base64 pieces |
| `restart_router.sh NAME\|all` | Restart the test routers from `router-NAME.toml` |
| `start_r34.sh` | Start two adjacent range nodes from imported databases (ordinary port for the router, admin port for the tests) |
| `start_range_remote.sh` | Start a range node on another machine, reachable by the router (`ROUTER_IP`) |
| `swap_to.sh BINARY TAG` | Restart a range node on another xrpld binary (version tests); records the database files before and after |
| `proxy.py LISTEN HOST PORT [DELAY [OLD NEW]]` | A TCP proxy for failure tests: delays a node (slow replica) and can rewrite `complete_ledgers` in its answers (replica reporting other ledgers). Section H2 uses two routers behind it (`RT_SLOW`, `RT_TRIM`) |
