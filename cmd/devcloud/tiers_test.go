// SPDX-License-Identifier: Apache-2.0

package main

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/skyoo2003/devcloud/internal/config"
	"github.com/skyoo2003/devcloud/internal/plugin"
)

var startupTierRow = regexp.MustCompile("(?m)^\\| `(tier\\d)` \\| [^:|]+: ([^|]+) \\|\\r?$")

// TestDocumentedTiersStartRegisteredServices checks each tier row in
// docs/configuration.md: every service it names must be registered, and it must
// name exactly the services that the tier starts.
func TestDocumentedTiersStartRegisteredServices(t *testing.T) {
	doc, err := os.ReadFile(filepath.Join(repoRoot(t), "docs", "configuration.md"))
	if err != nil {
		t.Fatal(err)
	}
	rows := startupTierRow.FindAllStringSubmatch(string(doc), -1)
	if len(rows) != 3 {
		t.Fatalf("found %d tier rows in docs/configuration.md, want 3", len(rows))
	}

	registered := make(map[string]bool)
	for _, id := range plugin.DefaultRegistry.RegisteredServices() {
		registered[id] = true
	}
	for _, row := range rows {
		tier, ids := row[1], strings.Split(strings.TrimSpace(row[2]), ", ")
		t.Setenv("DEVCLOUD_SERVICES", tier)
		cfg, _, err := config.LoadOrDefault("")
		if err != nil {
			t.Fatal(err)
		}
		documented := make(map[string]bool)
		for _, id := range ids {
			documented[id] = true
			if !registered[id] {
				t.Errorf("%s: %q is not a registered service", tier, id)
			}
		}
		for id := range registered {
			p, _ := plugin.DefaultRegistry.Construct(id)
			if plugin.ProviderOf(p) != plugin.DefaultProvider {
				continue
			}
			if starts := cfg.Service(id).Enabled; starts != documented[id] {
				t.Errorf("%s: %s starts = %v, documented = %v", tier, id, starts, documented[id])
			}
		}
	}
}
