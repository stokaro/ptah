package provider

// SequenceStartIsNextValueFeature reports that the start value an engine's
// inspection returns is the next value its sequence will issue, rather than
// the START WITH value used to create it. The provider and each engine with
// that behavior list the feature, and the host then treats a declared start
// the counter has reached as unchanged. It adds no wire field and requires no
// host acknowledgement.
const SequenceStartIsNextValueFeature = "schema.sequence-start-is-next-value"
