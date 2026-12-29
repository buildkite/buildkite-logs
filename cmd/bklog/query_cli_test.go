package main

import (
	"bytes"
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	buildkitelogs "github.com/buildkite/buildkite-logs"
)

func TestWriteJSONLinesStripANSI(t *testing.T) {
	entry := buildkitelogs.ParquetLogEntry{
		RowNumber: 4, Timestamp: 1763676757181, Flags: 1,
		Content: "  \x1b[31merror\x1b[0m\t", Group: "--- \x1b[32mbuild\x1b[0m\r",
	}
	clean := entry
	clean.Content = "  error\t"
	clean.Group = "--- build\r"
	entries := []buildkitelogs.ParquetLogEntry{entry}

	checkJSONLine(t, entries, true, clean)
	checkJSONLine(t, entries, false, entry)
	checkJSONLine(t, []buildkitelogs.GroupInfo{{Name: entry.Group}}, true,
		buildkitelogs.GroupInfo{Name: clean.Group})

	result := buildkitelogs.SearchResult{
		Match: entry, BeforeContext: []buildkitelogs.ParquetLogEntry{entry},
		AfterContext: []buildkitelogs.ParquetLogEntry{entry},
	}
	results := []buildkitelogs.SearchResult{result}
	checkJSONLine(t, results, true, buildkitelogs.SearchResult{
		Match: clean, BeforeContext: []buildkitelogs.ParquetLogEntry{clean},
		AfterContext: []buildkitelogs.ParquetLogEntry{clean},
	})
	if result.BeforeContext[0] != entry || result.AfterContext[0] != entry {
		t.Fatal("JSON output modified the search context")
	}
	checkJSONLine(t, results, false, result)
}

func checkJSONLine[T any](t *testing.T, entries []T, stripANSI bool, want T) {
	t.Helper()
	var buf bytes.Buffer
	if err := writeJSONLines(entries, &buf, stripANSI); err != nil {
		t.Fatal(err)
	}
	var got T
	if err := json.Unmarshal(buf.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("stripANSI=%t: got %#v, want %#v", stripANSI, got, want)
	}
}

func TestQueryConfigStripANSI(t *testing.T) {
	// Test that QueryConfig includes the StripANSI field
	config := QueryConfig{
		StripANSI: true,
	}

	if !config.StripANSI {
		t.Error("StripANSI field should be true")
	}
}

func TestFormatLogEntriesWithStripANSI(t *testing.T) {
	entries := []buildkitelogs.ParquetLogEntry{
		{
			Timestamp: 1640995200000, // 2022-01-01 00:00:00
			Content:   "\x1b[31mError: test failed\x1b[0m",
			Group:     "\x1b[32mTest Group\x1b[0m",
		},
		{
			Timestamp: 1640995200000,
			Content:   "Normal log line without ANSI",
			Group:     "Normal Group",
		},
	}

	// Test with StripANSI disabled
	config := &QueryConfig{
		RawOutput: true,
		StripANSI: false,
	}

	// Verify content is not modified when StripANSI is false
	for _, entry := range entries {
		actualContent := entry.CleanContent(config.StripANSI)
		actualGroup := entry.CleanGroup(config.StripANSI)

		if config.StripANSI == false && strings.Contains(entry.Content, "\x1b[") {
			if !strings.Contains(actualContent, "\x1b[") {
				t.Errorf("ANSI codes should be preserved when StripANSI=false. Got %q", actualContent)
			}
		}

		if config.StripANSI == false && strings.Contains(entry.Group, "\x1b[") {
			if !strings.Contains(actualGroup, "\x1b[") {
				t.Errorf("ANSI codes should be preserved in group when StripANSI=false. Got %q", actualGroup)
			}
		}
	}

	// Test with StripANSI enabled
	config.StripANSI = true

	// Verify content is modified when StripANSI is true
	for _, entry := range entries {
		actualContent := entry.CleanContent(config.StripANSI)
		actualGroup := entry.CleanGroup(config.StripANSI)

		if strings.Contains(actualContent, "\x1b[") {
			t.Errorf("ANSI codes should be stripped from content when StripANSI=true. Got %q", actualContent)
		}

		if strings.Contains(actualGroup, "\x1b[") {
			t.Errorf("ANSI codes should be stripped from group when StripANSI=true. Got %q", actualGroup)
		}

		// Test that whitespace is also trimmed
		if strings.HasPrefix(actualContent, " ") || strings.HasSuffix(actualContent, " ") {
			t.Errorf("Content should be trimmed. Got %q", actualContent)
		}

		if strings.HasPrefix(actualGroup, " ") || strings.HasSuffix(actualGroup, " ") {
			t.Errorf("Group should be trimmed. Got %q", actualGroup)
		}
	}
}

func TestStripANSIIntegration(t *testing.T) {
	// Test that the ANSI stripping integration works correctly
	testContent := "\x1b[31;1mError:\x1b[0m \x1b[31mtest failed\x1b[0m"
	expectedContent := "Error: test failed"

	actualContent := buildkitelogs.StripANSI(testContent)

	if actualContent != expectedContent {
		t.Errorf("StripANSI() = %q, want %q", actualContent, expectedContent)
	}
}
