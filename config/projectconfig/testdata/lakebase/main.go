// Command lakebase stands in for the Databricks CLI in project tests.
package main

import (
	"fmt"
	"os"
	"slices"
)

func main() {
	expected := []string{"postgres", "generate-database-credential", "projects/shop/branches/main/endpoints/primary", "-o", "json"}
	if profile := os.Getenv("TEST_LAKEBASE_PROFILE"); profile != "" {
		expected = append(expected, "--profile", profile)
	}
	if !slices.Equal(os.Args[1:], expected) {
		os.Exit(2)
	}
	switch os.Getenv("TEST_LAKEBASE_RESULT") {
	case "failure":
		fmt.Fprintln(os.Stderr, "private-diagnostic")
		os.Exit(1)
	case "invalid":
		fmt.Print("private-diagnostic")
	default:
		fmt.Print(`{"token":"demo/a+b="}`)
	}
}
