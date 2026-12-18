package snapshotv1

// MaxMessageBytes allows full snapshots with many domains through gRPC's 4 MiB default.
const MaxMessageBytes = 1 << 30
