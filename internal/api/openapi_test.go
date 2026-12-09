package api

import (
	"encoding/json"
	"maps"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// specFile is the OpenAPI description of this API.
const specFile = "../../docs/openapi.yaml"

// yamlKey matches a mapping key line: indent, key (maybe quoted), value.
var yamlKey = regexp.MustCompile(`^( *)("[^"]*"|[^\s"#:-][^:]*):(?: +(.*))?$`)

// yamlChildren returns the keys of the mapping at path in a YAML file
// written in block style (like docs/openapi.yaml). It is no general YAML
// parser, but enough for the spec and keeps the module free of one.
func yamlChildren(t *testing.T, file string, path ...string) []string {
	t.Helper()
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	type level struct {
		indent int
		key    string
	}
	var stack []level
	var keys []string
	block := -1 // inside a block scalar (| or >) of a key with this indent
	for _, line := range strings.Split(string(data), "\n") {
		trimmed := strings.TrimSpace(line)
		indent := len(line) - len(strings.TrimLeft(line, " "))
		if block >= 0 {
			if trimmed == "" || indent > block {
				continue
			}
			block = -1
		}
		m := yamlKey.FindStringSubmatch(line)
		if m == nil {
			continue // empty, comment, list item or flow content
		}
		for len(stack) > 0 && stack[len(stack)-1].indent >= indent {
			stack = stack[:len(stack)-1]
		}
		key := strings.Trim(m[2], `"`)
		if len(stack) == len(path) {
			match := true
			for i, l := range stack {
				match = match && l.key == path[i]
			}
			if match {
				keys = append(keys, key)
			}
		}
		stack = append(stack, level{indent, key})
		if v := strings.TrimSpace(m[3]); strings.HasPrefix(v, "|") || strings.HasPrefix(v, ">") {
			block = indent
		}
	}
	if len(keys) == 0 {
		t.Fatalf("%s: nothing at %v", file, path)
	}
	return keys
}

// Every route of server.go is in docs/openapi.yaml and vice versa.
func TestOpenAPIRoutes(t *testing.T) {
	var spec []string
	for _, path := range yamlChildren(t, specFile, "paths") {
		for _, method := range yamlChildren(t, specFile, "paths", path) {
			spec = append(spec, strings.ToUpper(method)+" "+path)
		}
	}
	var code []string
	for _, r := range (&Server{}).routes() {
		code = append(code, r.pattern)
	}
	slices.Sort(spec)
	slices.Sort(code)
	if !slices.Equal(spec, code) {
		t.Errorf("routes differ:\n  docs/openapi.yaml %v\n  server.go         %v", spec, code)
	}
}

// The Status schema of the spec lists exactly the fields of GET /status.
func TestOpenAPIStatusFields(t *testing.T) {
	env := newTestEnv(t)
	resp, err := env.srv.Client().Get(env.srv.URL + "/status")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var st map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		t.Fatal(err)
	}

	got := slices.Sorted(maps.Keys(st))
	spec := yamlChildren(t, specFile, "components", "schemas", "Status", "properties")
	slices.Sort(spec)
	if !slices.Equal(spec, got) {
		t.Errorf("status fields differ:\n  docs/openapi.yaml %v\n  GET /status       %v", spec, got)
	}
}

// The error codes in the Error schema of the spec are exactly the codes
// writeErr (errors.go) can return.
func TestOpenAPIErrorCodes(t *testing.T) {
	spec, err := os.ReadFile(specFile)
	if err != nil {
		t.Fatal(err)
	}
	// The enum list: "- CODE  # status" lines after "enum:" in the Error schema.
	block := regexp.MustCompile(`(?s)Error:\n.*?enum:\n(.*?)\n\s*message:`).FindSubmatch(spec)
	if block == nil {
		t.Fatal("no enum in the Error schema of the spec")
	}
	var inSpec []string
	for _, m := range regexp.MustCompile(`-\s+([A-Z_]+)`).FindAllSubmatch(block[1], -1) {
		inSpec = append(inSpec, string(m[1]))
	}

	src, err := os.ReadFile("errors.go")
	if err != nil {
		t.Fatal(err)
	}
	var inCode []string
	for _, m := range regexp.MustCompile(`, "([A-Z_]+)", `).FindAllSubmatch(src, -1) {
		inCode = append(inCode, string(m[1]))
	}
	slices.Sort(inSpec)
	slices.Sort(inCode)
	inCode = slices.Compact(inCode)
	if !slices.Equal(inSpec, inCode) {
		t.Errorf("error codes differ:\n  docs/openapi.yaml %v\n  errors.go         %v", inSpec, inCode)
	}
}
