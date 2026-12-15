# Messaging

## Goal

Protect unacknowledged messages from premature retention.

## Decision

Each consumer has a committed and a delivered cursor. Reads consume credit until cumulative acknowledgements advance. Reconnect resets delivery to the committed cursor. Trim whole closed segments only below the slowest acknowledgement, and apply producer backpressure at the segment cap.

## Constraints

In-memory single broker with fixed subscribers. Payloads are strings. Offsets are exclusive for acknowledgements. A disconnected subscriber can deliberately stall writers. Long-lived streams must rotate before integer offset exhaustion.

## Verification

Hold back an acknowledgement while publishing. Verify retention limits and exercise concurrent writers with the Go race detector. Run [the checks](../engine_test.go) with `bash verify.sh`. The optional `bash benchmark.sh` measures the full verification cycle, including tool startup and compilation where applicable.
