# Turso Blocking Checkpoint Sibling Read Specification

TLA+ specification for how a B-tree balance reads its sibling pages during a
blocking MVCC checkpoint. It reproduces a bug: the checkpoint can loop forever.
The specification itself (`CheckpointSiblings.tla`) is the primary
documentation — generate the PDF for a typeset version.

## Quick Start

```bash
# Print the behavior that freezes the checkpoint (a few seconds)
make reproduce

# Check the configurations in which the checkpoint cannot freeze
make check

# Generate PDF
make CheckpointSiblings.pdf
```

## Configurations

| File | Question | Result |
|---|---|---|
| `CurrentCode.cfg` | Does the checkpoint always continue? | No. TLC prints the freeze. |
| `Permanent.cfg` | Can a frozen checkpoint continue later? | No |
| `InOrder.cfg` | Can it freeze if I/O completes in the order of submission? | No |
| `AfterAllocation.cfg` | Can it freeze if a page allocation came just before the balance? | No |
| `StepOnYield.cfg` | Can it freeze if the waiter steps I/O for an explicit yield? | No |
| `KeepSiblings.cfg` | Can it freeze if the balance keeps the siblings that it has read? | No |

The test `mvcc::checkpoint_sibling_reads` in `tests/integration/` makes the
same behavior happen in `turso_core`.
