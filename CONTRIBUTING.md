# Contributing

Run `bash verify.sh` before proposing changes. Include a minimal reproducer for each behavioral fix. Update [engine_test.go](engine_test.go) and describe the effect on memory use and running time.

In-memory single broker with fixed subscribers. Payloads are strings. Offsets are exclusive for acknowledgements. A disconnected subscriber can deliberately stall writers. Long-lived streams must rotate before integer offset exhaustion.
