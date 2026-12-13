# Demo on one machine

Five nodes `127.0.0.1:8081`–`8085` (`topologies/demo5.json`: a ring with
the chord 8081–8083), three RabbitMQ brokers in Docker, logs in `logs/`.
Manual commands: `docs/MANUAL.md`. Three VMs: `docs/DEMO_VM.md`.

```sh
export PATH=/opt/homebrew/bin:$PATH   # bash 4+
caffeinate -dims &
colima start                          # Docker on the Mac, if not running
docker compose up -d                  # brokers
docker compose --profile viewer up -d viewer    # https://localhost:8443/?load
scripts/demo/00_start.sh              # nodes with -v, 50 ms steps, collector
```

```sh
scripts/demo.sh        # list
scripts/demo.sh 05     # one scenario (at most ~1 min each)
scripts/demo.sh all    # all, from a fresh system, with a table
scripts/demo/99_reset.sh [--hard]     # healthy again
```

Stop: `pkill -f bin/node; pkill -f bin/collector; docker compose stop`.
