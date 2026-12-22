# Palo Alto Generator

**Class:** Producer (embed-eligible; see [docs/embed.md](../embed.md))

The Palo Alto generator generates realistic Palo Alto firewall syslog entries in the standard Palo Alto log format. These logs are suitable for testing Palo Alto firewall log processing and analysis systems.

## Example Logs

A TRAFFIC log. The columns follow the field order PAN-OS publishes for traffic logs: subtype at position 4 (counting from 0), source and destination port at 24 and 25, action at 30, session end reason at 46.

```
Dec 22 15:37:10 1,2026/12/22 15:37:10,04173180097,TRAFFIC,end,2049,2026/12/22 15:37:10,139.47.78.51,192.168.206.90,139.47.78.51,192.168.206.90,allow-outbound,,,incomplete,vsys1,untrusted,trusted,ethernet1/3,ethernet1/2,log-forwarding-default,2026/12/22 15:37:10,613678,1,5986,22,5986,22,0x400064,udp,allow,398,198,200,5,2026/12/22 15:37:10,83,any,0,109604,0x0,United States,192.168.0.0-192.168.255.255,0,5,0,aged-out,0,0,0,0,,from-policy,,,0,,0,,N/A,0,0,0,0
```

## Configuration

| YAML Path | Flag Name | Environment Variable | Default | Description |
|-----------|-----------|---------------------|---------|-------------|
| `generator.type` | `--generator-type` | `BLITZ_GENERATOR_TYPE` | `nop` | Generator type. Set to `palo-alto` to use this generator. |
| `generator.palo-alto.workers` | `--generator-palo-alto-workers` | `BLITZ_GENERATOR_PALO_ALTO_WORKERS` | `1` | Number of Palo Alto generator workers (must be ≥ 1) |
| `generator.palo-alto.rate` | `--generator-palo-alto-rate` | `BLITZ_GENERATOR_PALO_ALTO_RATE` | `1s` | Rate at which logs are generated per worker (duration format) |

## Example Configuration

```yaml
generator:
  type: palo-alto
  palo-alto:
    workers: 2
    rate: 500ms
```

## Metrics

The Palo Alto generator exposes the following metrics:

- **`blitz_generator_logs_generated_total`** (Counter): Total number of logs generated
- **`blitz_generator_workers_active`** (Gauge): Number of active worker goroutines
- **`blitz_generator_write_errors_total`** (Counter): Total number of write errors, labeled by `error_type` (`unknown` or `timeout`)

All metrics include a `component` label set to `generator_paloalto`.

