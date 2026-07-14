package proto

// ProtocolVersion is the wire-protocol version spoken by this module.
// A worker sends it in the Hello message; the hub rejects mismatches.
// Bump it on any breaking change to hub.proto semantics.
const ProtocolVersion uint32 = 1
