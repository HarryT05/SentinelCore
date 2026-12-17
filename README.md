# SentinelCore

A cross-platform Security Information and Event Management
(SIEM) and automated incident response platform written in Go.

## Project Objectives

- Concurrent security event ingestion
- Configurable threat detection rules
- Multi-stage event correlation
- Network packet analysis
- Custom honeypot services
- Endpoint security monitoring
- Automated incident response
- MITRE ATT&CK integration
- Cross-platform compatibility

## Supported Platforms

- macOS
- Windows
- Linux

## Development Status

Currently under development.




## Performance and Reliability

SentinelCore implements a lightweight, concurrent event ingestion pipeline using Go channels, configurable worker pools, atomic statistics, context-aware backpressure and thread-safe graceful shutdown.

### Benchmark Environment

- CPU: Apple M2
- Operating system: macOS
- Architecture: ARM64
- Benchmark duration: 2 seconds per configuration

### Worker Pool Performance

Buffer capacity fixed at 100 events.

| Workers | ns/op | Events/sec | B/op | Allocations/op |
|---:|---:|---:|---:|---:|
| 1 | 922.7 | 1,083,810 | 112 | 3 |
| 2 | 1,017 | 983,690 | 112 | 3 |
| 4 | 1,163 | 859,547 | 112 | 3 |
| 8 | 1,330 | 752,011 | 112 | 3 |
| 16 | 1,342 | 745,214 | 112 | 3 |

### Buffer Capacity Performance

Worker count fixed at four.

| Buffer Capacity | ns/op | Events/sec |
|---:|---:|---:|
| 0 | 1,211 | 825,885 |
| 10 | 1,121 | 892,413 |
| 100 | 1,137 | 879,249 |
| 1,000 | 1,130 | 885,286 |
| 10,000 | 1,144 | 874,408 |

### Reliability

- 20 passing ingestion tests.
- 1,000,000 unique security events verified across 50 repeated concurrency stress-test runs.
- No missing or duplicated events observed during delivery stress tests.
- No data races detected using the Go race detector.
- Concurrent shutdown and graceful worker termination verified.
- Context-aware cancellation and submission timeouts tested.

### Benchmark Limitations

These benchmarks measure event construction, validation, ingestion, worker dispatch and statistics collection using a single producer and a no-op event handler.

They represent baseline ingestion performance rather than complete SIEM throughput. Performance will be reassessed following the introduction of detection rules, event correlation and persistent storage.