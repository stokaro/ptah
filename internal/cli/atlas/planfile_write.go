package atlas

// writeAtlasPlanDocument publishes only explicit outputs over an existing file.
func writeAtlasPlanDocument(path string, document []byte, outputMode atlasSchemaPlanOutputMode) error {
	return publishAtlasDocument(path, document, "plan", outputMode)
}
