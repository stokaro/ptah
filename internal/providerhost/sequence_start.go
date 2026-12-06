package providerhost

// sequenceStartIsNextValueFeature is the one-way engine feature a provider
// lists when its inspection returns the sequence counter's next value as the
// start. Keep this local until the root module consumes the SDK release that
// exports provider.SequenceStartIsNextValueFeature.
const sequenceStartIsNextValueFeature = "schema.sequence-start-is-next-value"
